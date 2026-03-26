// Package sstable implements immutable Sorted String Tables — the on-disk format
// that stores flushed memtable contents. SSTables are write-once, read-many.
//
// SSTable on-disk layout:
//
//	┌────────────────────────────────────────────────┐
//	│  Data block 0  (≤ 4KB, CRC32 at end)           │
//	│  Data block 1                                   │
//	│  ...                                            │
//	│  Index block   (sparse: first key → offset)    │
//	│  Footer        (fixed 52 bytes)                 │
//	└────────────────────────────────────────────────┘
//
// Data block entry format:
//
//	[key_len 4B][val_len 4B][seq_no 8B][type 1B][key bytes][val bytes]
//
// Each block ends with a CRC32 of all preceding bytes.
// The CRC catches both bit-rot and torn writes at the block level.
package sstable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

const (
	BlockTargetSize = 4096             // aim for 4KB blocks
	entryHeaderSize = 4 + 4 + 8 + 1   // key_len + val_len + seq_no + type
	sstableMagic    = uint64(0xDB4775248B652F59)
	FooterSize      = 52 // 6×8B fields + 4B CRC
)

// BlockWriter accumulates key-value entries and serializes them as a single block.
// Caller decides when to call Finish() based on Size() vs BlockTargetSize.
type BlockWriter struct {
	buf     bytes.Buffer
	count   int
	lastKey []byte
}

// Add appends an entry. Keys must be added in sorted order.
func (b *BlockWriter) Add(key, value []byte, seqNo uint64, recType encoding.RecordType) {
	var hdr [entryHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:], uint32(len(key)))
	binary.LittleEndian.PutUint32(hdr[4:], uint32(len(value)))
	binary.LittleEndian.PutUint64(hdr[8:], seqNo)
	hdr[16] = byte(recType)
	b.buf.Write(hdr[:])
	b.buf.Write(key)
	b.buf.Write(value)
	b.count++
	b.lastKey = append(b.lastKey[:0], key...)
}

// Finish serializes the block and appends the CRC32 checksum.
// The returned bytes are the complete, immutable block.
func (b *BlockWriter) Finish() []byte {
	data := b.buf.Bytes()
	checksum := crc32.ChecksumIEEE(data)
	var crcBuf [4]byte
	binary.LittleEndian.PutUint32(crcBuf[:], checksum)
	result := make([]byte, len(data)+4)
	copy(result, data)
	copy(result[len(data):], crcBuf[:])
	b.buf.Reset()
	b.count = 0
	b.lastKey = nil
	return result
}

func (b *BlockWriter) Size() int    { return b.buf.Len() }
func (b *BlockWriter) Count() int   { return b.count }
func (b *BlockWriter) LastKey() []byte { return b.lastKey }
func (b *BlockWriter) Empty() bool  { return b.count == 0 }

// BlockReader decodes entries from a completed block.
type BlockReader struct {
	data []byte
	pos  int
}

// NewBlockReader verifies the block CRC and returns a reader positioned at entry 0.
func NewBlockReader(data []byte) (*BlockReader, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("sstable: block too small (%d bytes)", len(data))
	}
	payload := data[:len(data)-4]
	storedCRC := binary.LittleEndian.Uint32(data[len(data)-4:])
	if computed := crc32.ChecksumIEEE(payload); computed != storedCRC {
		return nil, fmt.Errorf("sstable: block CRC mismatch stored=%08x computed=%08x", storedCRC, computed)
	}
	return &BlockReader{data: payload}, nil
}

// Next decodes the next entry. Returns ok=false when the block is exhausted.
func (r *BlockReader) Next() (key, value []byte, seqNo uint64, recType encoding.RecordType, ok bool) {
	if r.pos+entryHeaderSize > len(r.data) {
		return nil, nil, 0, 0, false
	}
	keyLen := int(binary.LittleEndian.Uint32(r.data[r.pos:]))
	valLen := int(binary.LittleEndian.Uint32(r.data[r.pos+4:]))
	seqNo = binary.LittleEndian.Uint64(r.data[r.pos+8:])
	recType = encoding.RecordType(r.data[r.pos+16])
	r.pos += entryHeaderSize
	if r.pos+keyLen+valLen > len(r.data) {
		return nil, nil, 0, 0, false
	}
	key = r.data[r.pos : r.pos+keyLen]
	r.pos += keyLen
	value = r.data[r.pos : r.pos+valLen]
	r.pos += valLen
	return key, value, seqNo, recType, true
}

// Seek positions the reader at or after targetKey (linear scan from current position).
// For binary search, use the sparse index to find the right block first.
func (r *BlockReader) SeekToKey(targetKey []byte) {
	savedPos := r.pos
	for {
		pos := r.pos
		key, _, _, _, ok := r.Next()
		if !ok {
			r.pos = savedPos
			return
		}
		if bytes.Compare(key, targetKey) >= 0 {
			r.pos = pos // rewind to the matching entry
			return
		}
	}
}

// IndexEntry points from a first-key to a data block's offset and size.
type IndexEntry struct {
	FirstKey    []byte
	BlockOffset int64
	BlockSize   int32
}

// EncodeIndex serializes a sparse index as a byte slice.
func EncodeIndex(entries []IndexEntry) []byte {
	var buf bytes.Buffer
	var n [4]byte
	binary.LittleEndian.PutUint32(n[:], uint32(len(entries)))
	buf.Write(n[:])
	for _, e := range entries {
		var hdr [4 + 8 + 4]byte
		binary.LittleEndian.PutUint32(hdr[0:], uint32(len(e.FirstKey)))
		binary.LittleEndian.PutUint64(hdr[4:], uint64(e.BlockOffset))
		binary.LittleEndian.PutUint32(hdr[12:], uint32(e.BlockSize))
		buf.Write(hdr[:])
		buf.Write(e.FirstKey)
	}
	return buf.Bytes()
}

// DecodeIndex parses a sparse index from bytes.
func DecodeIndex(data []byte) ([]IndexEntry, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("sstable: index too small")
	}
	n := int(binary.LittleEndian.Uint32(data[:4]))
	pos := 4
	entries := make([]IndexEntry, 0, n)
	for i := 0; i < n; i++ {
		if pos+16 > len(data) {
			return nil, fmt.Errorf("sstable: truncated index at entry %d", i)
		}
		keyLen := int(binary.LittleEndian.Uint32(data[pos:]))
		offset := int64(binary.LittleEndian.Uint64(data[pos+4:]))
		size := int32(binary.LittleEndian.Uint32(data[pos+12:]))
		pos += 16
		if pos+keyLen > len(data) {
			return nil, fmt.Errorf("sstable: truncated index key at entry %d", i)
		}
		entries = append(entries, IndexEntry{
			FirstKey:    append([]byte(nil), data[pos:pos+keyLen]...),
			BlockOffset: offset,
			BlockSize:   size,
		})
		pos += keyLen
	}
	return entries, nil
}

// Footer is the fixed-size tail of every SSTable file.
type Footer struct {
	IndexOffset int64
	IndexSize   int64
	BloomOffset int64 // 0 until Phase 3
	BloomSize   int64 // 0 until Phase 3
	NumEntries  int64
	Magic       uint64
}

// EncodeFooter serializes the footer + CRC into exactly FooterSize bytes.
func EncodeFooter(f Footer) []byte {
	buf := make([]byte, FooterSize)
	binary.LittleEndian.PutUint64(buf[0:], uint64(f.IndexOffset))
	binary.LittleEndian.PutUint64(buf[8:], uint64(f.IndexSize))
	binary.LittleEndian.PutUint64(buf[16:], uint64(f.BloomOffset))
	binary.LittleEndian.PutUint64(buf[24:], uint64(f.BloomSize))
	binary.LittleEndian.PutUint64(buf[32:], uint64(f.NumEntries))
	binary.LittleEndian.PutUint64(buf[40:], f.Magic)
	checksum := crc32.ChecksumIEEE(buf[:48])
	binary.LittleEndian.PutUint32(buf[48:], checksum)
	return buf
}

// DecodeFooter parses and validates a footer from FooterSize bytes.
func DecodeFooter(data []byte) (Footer, error) {
	if len(data) != FooterSize {
		return Footer{}, fmt.Errorf("sstable: footer size %d != %d", len(data), FooterSize)
	}
	storedCRC := binary.LittleEndian.Uint32(data[48:])
	if computed := crc32.ChecksumIEEE(data[:48]); computed != storedCRC {
		return Footer{}, fmt.Errorf("sstable: footer CRC mismatch stored=%08x computed=%08x", storedCRC, computed)
	}
	f := Footer{
		IndexOffset: int64(binary.LittleEndian.Uint64(data[0:])),
		IndexSize:   int64(binary.LittleEndian.Uint64(data[8:])),
		BloomOffset: int64(binary.LittleEndian.Uint64(data[16:])),
		BloomSize:   int64(binary.LittleEndian.Uint64(data[24:])),
		NumEntries:  int64(binary.LittleEndian.Uint64(data[32:])),
		Magic:       binary.LittleEndian.Uint64(data[40:]),
	}
	if f.Magic != sstableMagic {
		return Footer{}, fmt.Errorf("sstable: bad magic %016x", f.Magic)
	}
	return f, nil
}
