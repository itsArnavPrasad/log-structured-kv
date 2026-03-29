package sstable

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"os"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

// Writer writes a new SSTable to disk from a sorted stream of entries.
//
// Usage:
//
//	w, _ := NewWriter(path)
//	for _, entry := range sortedEntries {   // keys MUST be ascending
//	    w.Add(entry.Key, entry.Value, entry.SeqNo, entry.RecType)
//	}
//	w.Finish()
type Writer struct {
	f          *os.File
	bw         *bufio.Writer
	block      *BlockWriter
	blockFirst []byte // first key of the current (unflushed) block
	index      []IndexEntry
	offset     int64

	seqMax     uint64
	numEntries int64
}

// NewWriter creates an SSTable writer at path.
func NewWriter(path string) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("sstable.Writer: create %s: %w", path, err)
	}
	return &Writer{
		f:     f,
		bw:    bufio.NewWriterSize(f, 64*1024),
		block: &BlockWriter{},
	}, nil
}

// Add appends an entry. Keys must be in sorted ascending order.
func (w *Writer) Add(key, value []byte, seqNo uint64, recType encoding.RecordType) error {
	if w.block.Empty() {
		// First entry in a new block — record its key for the sparse index.
		w.blockFirst = append(w.blockFirst[:0], key...)
	}
	w.block.Add(key, value, seqNo, recType)
	w.numEntries++
	if seqNo > w.seqMax {
		w.seqMax = seqNo
	}
	if w.block.Size() >= BlockTargetSize {
		return w.flushCurrentBlock()
	}
	return nil
}

func (w *Writer) flushCurrentBlock() error {
	if w.block.Empty() {
		return nil
	}
	blockData := w.block.Finish() // resets the BlockWriter
	w.index = append(w.index, IndexEntry{
		FirstKey:    append([]byte(nil), w.blockFirst...),
		BlockOffset: w.offset,
		BlockSize:   int32(len(blockData)),
	})
	w.blockFirst = nil
	n, err := w.bw.Write(blockData)
	w.offset += int64(n)
	return err
}

// Finish seals the SSTable: flushes the last data block, writes the
// sparse index, writes the footer, then closes the file.
//
// The footer CRC guarantees that a crashed partial write of the footer is
// detected on the next open — the SSTable is treated as corrupt and excluded.
func (w *Writer) Finish() error {
	if err := w.flushCurrentBlock(); err != nil {
		return err
	}

	// Sparse index
	indexOffset := w.offset
	indexData := EncodeIndex(w.index)
	n, err := w.bw.Write(indexData)
	if err != nil {
		return err
	}
	w.offset += int64(n)

	// Footer
	footer := Footer{
		IndexOffset: indexOffset,
		IndexSize:   int64(n),
		BloomOffset: 0, // populated in Phase 3
		BloomSize:   0,
		NumEntries:  w.numEntries,
		Magic:       sstableMagic,
	}
	if _, err := w.bw.Write(EncodeFooter(footer)); err != nil {
		return err
	}
	if err := w.bw.Flush(); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	return w.f.Close()
}

// BytesWritten returns the number of bytes written so far (before Finish).
func (w *Writer) BytesWritten() int64 { return w.offset }

// firstKeyFromBlock reads the first key from a serialized block (for extractFirstKey helper).
func firstKeyFromBlock(blockData []byte) []byte {
	if len(blockData) < entryHeaderSize+4 { // 4 = CRC at end
		return nil
	}
	keyLen := int(binary.LittleEndian.Uint32(blockData[0:]))
	start := entryHeaderSize
	end := start + keyLen
	if end > len(blockData)-4 {
		return nil
	}
	return append([]byte(nil), blockData[start:end]...)
}
