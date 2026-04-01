package sstable

import (
	"bytes"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

// SSTableIterator provides ordered forward-scan over an SSTable.
// It fetches blocks on demand as the scan progresses across block boundaries.
type SSTableIterator struct {
	reader   *Reader
	blockIdx int         // current block index in the sparse index
	blk      *BlockReader // current block reader (nil = needs to load)
	startKey []byte      // skip entries before this key

	// current entry (valid after a successful advance)
	key     []byte
	value   []byte
	seqNo   uint64
	recType encoding.RecordType
	valid   bool
}

// Valid returns true if the iterator is positioned on a valid entry.
func (it *SSTableIterator) Valid() bool { return it.valid }

// Key returns the current key. Only valid when Valid() is true.
func (it *SSTableIterator) Key() []byte { return it.key }

// Value returns the current value.
func (it *SSTableIterator) Value() []byte { return it.value }

// SeqNo returns the current sequence number.
func (it *SSTableIterator) SeqNo() uint64 { return it.seqNo }

// RecType returns whether this is a live value or a tombstone.
func (it *SSTableIterator) RecType() encoding.RecordType { return it.recType }

// Next advances to the next entry. Call Valid() after Next() to check success.
func (it *SSTableIterator) Next() {
	for {
		if it.blk == nil {
			// Load the next block.
			if it.blockIdx >= len(it.reader.index) {
				it.valid = false
				return
			}
			blk, err := it.reader.readBlock(it.blockIdx)
			if err != nil {
				it.valid = false
				return
			}
			it.blk = blk
			it.blockIdx++
			// Seek within the block if this is the first block and we have a start key.
			if it.startKey != nil {
				it.blk.SeekToKey(it.startKey)
			}
		}

		k, v, seq, rt, ok := it.blk.Next()
		if !ok {
			// Exhausted this block — move to the next.
			it.blk = nil
			continue
		}

		// Skip entries before startKey (only relevant for the first block).
		if it.startKey != nil && bytes.Compare(k, it.startKey) < 0 {
			continue
		}

		it.key = append(it.key[:0], k...)
		it.value = append(it.value[:0], v...)
		it.seqNo = seq
		it.recType = rt
		it.valid = true
		return
	}
}

// SeekToFirst positions the iterator at the very first entry.
func (it *SSTableIterator) SeekToFirst() {
	it.blockIdx = 0
	it.blk = nil
	it.startKey = nil
	it.valid = false
	it.Next()
}
