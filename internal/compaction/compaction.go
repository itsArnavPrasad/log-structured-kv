// Package compaction provides SSTable merge strategies for the LSM-tree engine.
//
// # Background
//
// SSTables accumulate as the memtable is flushed. Without compaction:
//   - Read amplification grows linearly with the number of SSTables (we must
//     check each one for every point lookup).
//   - Space amplification grows as multiple versions of the same key exist
//     across SSTables (old value + new value, each in a different file).
//   - Tombstones persist indefinitely — a deleted key occupies space in the
//     SSTable forever.
//
// Compaction addresses all three by merging SSTables: reading entries from N
// input SSTables, emitting only the most recent version of each key (dropping
// stale versions and tombstones where safe), and writing one or more output
// SSTables.
//
// # Tombstone safety
//
// A tombstone (RecordDelete) can only be dropped during compaction if the
// compaction reaches the bottommost level — otherwise the tombstone might hide
// an older version in a deeper level that has not yet been compacted.
//
// # This package
//
// compaction.go — merge core (merge-sort N sorted SSTable iterators)
// tiered.go     — size-tiered strategy: merge N same-size files when count ≥ threshold
// leveled.go    — leveled strategy: L0→L1 merge with non-overlapping L1+ invariant
package compaction

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/arnavprasad/kvstore/internal/encoding"
	"github.com/arnavprasad/kvstore/internal/sstable"
)

// MergeInputs takes a list of SSTable paths (sorted so that inputs[0] is
// newest), merges them into a single output SSTable at outputPath, dropping
// stale versions and — when dropTombstones is true — expired deletes.
//
// Returns the number of entries written to the output.
func MergeInputs(inputs []string, outputPath string, dropTombstones bool) (int64, error) {
	if len(inputs) == 0 {
		return 0, fmt.Errorf("compaction: no input files")
	}
	if err := os.MkdirAll(filepath.Dir(outputPath), 0755); err != nil {
		return 0, err
	}

	// Open readers for all input SSTables.
	readers := make([]*sstable.Reader, 0, len(inputs))
	iters := make([]*sstable.SSTableIterator, 0, len(inputs))
	for _, path := range inputs {
		r, err := sstable.OpenReader(path)
		if err != nil {
			return 0, fmt.Errorf("compaction: open %s: %w", path, err)
		}
		readers = append(readers, r)
		it := r.NewIterator(nil)
		it.SeekToFirst()
		iters = append(iters, it)
	}
	defer func() {
		for _, r := range readers {
			_ = r.Close()
		}
	}()

	w, err := sstable.NewWriter(outputPath)
	if err != nil {
		return 0, fmt.Errorf("compaction: create output %s: %w", outputPath, err)
	}

	written, err := mergeIterators(iters, w, dropTombstones)
	if err != nil {
		_ = os.Remove(outputPath)
		return 0, err
	}
	if err := w.Finish(); err != nil {
		_ = os.Remove(outputPath)
		return 0, err
	}
	return written, nil
}

// mergeIterators implements an N-way merge over sorted SSTable iterators.
//
// Since each SSTable iterator is already sorted, and the iterators are ordered
// newest-first (inputs[0] is newest), the merge works as follows:
//  1. Find the minimum key across all iterator heads.
//  2. Collect all entries for that key (from all iterators).
//  3. Emit only the one with the highest sequence number (newest).
//  4. Advance all iterators that were on that key.
//
// This is a simple O(N × k) per entry merge where N is the number of iterators
// and k is the number of entries. Phase 5 replaces this with a min-heap for
// O(log N × k) performance.
func mergeIterators(iters []*sstable.SSTableIterator, w *sstable.Writer, dropTombstones bool) (int64, error) {
	var written int64
	for {
		// Find the minimum key across all valid iterators.
		// Copy the key — iterators reuse their internal key buffer on Next(),
		// so a bare reference would be invalidated when we advance the iterator.
		var minKey []byte
		for _, it := range iters {
			if !it.Valid() {
				continue
			}
			if minKey == nil || string(it.Key()) < string(minKey) {
				minKey = append([]byte(nil), it.Key()...)
			}
		}
		if minKey == nil {
			break // all iterators exhausted
		}

		// Among all iterators at minKey, pick the one with the highest seqNo
		// (newest wins). The others represent stale versions — drop them.
		var bestSeq uint64
		var bestVal []byte
		var bestType encoding.RecordType
		found := false
		for _, it := range iters {
			if !it.Valid() || string(it.Key()) != string(minKey) {
				continue
			}
			if !found || it.SeqNo() > bestSeq {
				bestSeq = it.SeqNo()
				bestVal = append([]byte(nil), it.Value()...)
				bestType = it.RecType()
				found = true
			}
			it.Next()
		}

		// Tombstone GC: drop if this is a delete and we're at the bottommost level.
		if bestType == encoding.RecordDelete && dropTombstones {
			continue
		}

		if err := w.Add(minKey, bestVal, bestSeq, bestType); err != nil {
			return written, err
		}
		written++
	}
	return written, nil
}
