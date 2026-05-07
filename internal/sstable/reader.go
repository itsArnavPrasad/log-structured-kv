package sstable

import (
	"bytes"
	"fmt"
	"io"
	"os"

	"github.com/arnavprasad/kvstore/internal/bloom"
	"github.com/arnavprasad/kvstore/internal/encoding"
)

// Reader opens an existing SSTable for point lookups and sequential iteration.
//
// On open, it reads the footer, bloom filter, and sparse index into memory.
// Data blocks are read on demand (seek to block offset, read block_size bytes).
//
// Read path for a point lookup:
//  1. Check bloom filter — if "definitely no", return ErrNotFound immediately
//     without any disk I/O beyond the initial open. This is the key optimization:
//     for missing keys, we skip the entire SSTable.
//  2. Binary search the sparse index to find the candidate block.
//  3. Seek to block offset, read block_size bytes.
//  4. Verify block CRC, scan entries for key.
type Reader struct {
	f      *os.File
	footer Footer
	bf     *bloom.Filter // nil if this SSTable has no bloom filter
	index  []IndexEntry  // sparse index: kept in memory
	path   string
}

// OpenReader opens the SSTable at path, loads the footer, bloom filter, and
// sparse index.
func OpenReader(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("sstable.Reader: open %s: %w", path, err)
	}

	r := &Reader{f: f, path: path}
	if err := r.init(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return r, nil
}

func (r *Reader) init() error {
	// 1. Read the footer from the end of the file.
	info, err := r.f.Stat()
	if err != nil {
		return err
	}
	if info.Size() < FooterSize {
		return fmt.Errorf("sstable: file too small for footer (%d bytes)", info.Size())
	}
	footerBuf := make([]byte, FooterSize)
	if _, err := r.f.ReadAt(footerBuf, info.Size()-FooterSize); err != nil {
		return fmt.Errorf("sstable: read footer: %w", err)
	}
	footer, err := DecodeFooter(footerBuf)
	if err != nil {
		return err
	}
	r.footer = footer

	// 2. Load bloom filter (if present).
	if footer.BloomSize > 0 {
		bloomBuf := make([]byte, footer.BloomSize)
		if _, err := r.f.ReadAt(bloomBuf, footer.BloomOffset); err != nil {
			return fmt.Errorf("sstable: read bloom filter: %w", err)
		}
		bf, err := bloom.Decode(bloomBuf)
		if err != nil {
			return fmt.Errorf("sstable: decode bloom filter: %w", err)
		}
		r.bf = bf
	}

	// 3. Load the sparse index into memory.
	indexBuf := make([]byte, footer.IndexSize)
	if _, err := r.f.ReadAt(indexBuf, footer.IndexOffset); err != nil {
		return fmt.Errorf("sstable: read index: %w", err)
	}
	index, err := DecodeIndex(indexBuf)
	if err != nil {
		return err
	}
	r.index = index
	return nil
}

// Get returns the value for key, or (nil, ErrNotFound) if absent.
//
// Read path:
//  1. Check bloom filter — if "definitely no", return ErrNotFound immediately.
//  2. Binary search the sparse index to find the candidate block.
//  3. Seek to block offset, read block_size bytes.
//  4. Verify block CRC, scan entries for key.
func (r *Reader) Get(key []byte) ([]byte, encoding.RecordType, error) {
	v, _, rt, err := r.GetWithSeq(key)
	return v, rt, err
}

// GetWithSeq is like Get but also returns the write sequence number of the
// entry. The caller uses this to resolve conflicts when the same key appears
// in multiple SSTables (highest seqNo wins).
func (r *Reader) GetWithSeq(key []byte) (value []byte, seqNo uint64, recType encoding.RecordType, err error) {
	// Fast path: bloom filter says this key is definitely absent.
	if r.bf != nil && !r.bf.MayContain(key) {
		return nil, 0, 0, ErrNotFound
	}

	blockIdx := r.indexSearch(key)
	if blockIdx < 0 {
		return nil, 0, 0, ErrNotFound
	}

	blk, err := r.readBlock(blockIdx)
	if err != nil {
		return nil, 0, 0, err
	}
	for {
		k, v, seq, rt, ok := blk.Next()
		if !ok {
			break
		}
		cmp := bytes.Compare(k, key)
		if cmp == 0 {
			return append([]byte(nil), v...), seq, rt, nil
		}
		if cmp > 0 {
			break
		}
	}
	return nil, 0, 0, ErrNotFound
}

// HasBloom returns true if this SSTable has a bloom filter loaded.
func (r *Reader) HasBloom() bool { return r.bf != nil }

// indexSearch does a binary search on the sparse index to find the block
// whose key range contains key. Returns -1 if key is before all blocks.
//
// The invariant: block i contains keys in [index[i].FirstKey, index[i+1].FirstKey).
// The last block contains [index[last].FirstKey, +∞).
func (r *Reader) indexSearch(key []byte) int {
	lo, hi := 0, len(r.index)-1
	result := -1
	for lo <= hi {
		mid := (lo + hi) / 2
		cmp := bytes.Compare(r.index[mid].FirstKey, key)
		if cmp <= 0 {
			result = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return result
}

// readBlock reads and verifies the block at index position i.
func (r *Reader) readBlock(i int) (*BlockReader, error) {
	e := r.index[i]
	buf := make([]byte, e.BlockSize)
	if _, err := r.f.ReadAt(buf, e.BlockOffset); err != nil && err != io.EOF {
		return nil, fmt.Errorf("sstable: read block %d: %w", i, err)
	}
	return NewBlockReader(buf)
}

// NewIterator returns an iterator starting at or after start.
// If start is nil, iteration begins at the smallest key.
func (r *Reader) NewIterator(start []byte) *SSTableIterator {
	blockIdx := 0
	if start != nil {
		idx := r.indexSearch(start)
		if idx >= 0 {
			blockIdx = idx
		}
	}
	return &SSTableIterator{reader: r, blockIdx: blockIdx, startKey: start}
}

// NumEntries returns the total number of key-value pairs in this SSTable.
func (r *Reader) NumEntries() int64 { return r.footer.NumEntries }

// Path returns the file path.
func (r *Reader) Path() string { return r.path }

// Close closes the underlying file.
func (r *Reader) Close() error { return r.f.Close() }

// ErrNotFound is returned by Get when the key is absent from this SSTable.
var ErrNotFound = fmt.Errorf("sstable: key not found")
