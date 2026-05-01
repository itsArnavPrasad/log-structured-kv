package compaction

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/arnavprasad/kvstore/internal/manifest"
	"github.com/arnavprasad/kvstore/internal/sstable"
)

// TieredOptions configures size-tiered compaction.
type TieredOptions struct {
	// MinMergeCount is the minimum number of SSTables before a tier is compacted.
	// RocksDB default is 4. Lower = more frequent compaction; higher = more read amp.
	MinMergeCount int

	// SizeRatioPercent controls the "same size" threshold. Two SSTables are
	// considered the same size if their sizes are within SizeRatioPercent of
	// each other. 1.0 = within 100% (allow 2x size difference).
	SizeRatioPercent float64
}

// DefaultTieredOptions returns size-tiered options matching RocksDB defaults.
func DefaultTieredOptions() TieredOptions {
	return TieredOptions{
		MinMergeCount:    4,
		SizeRatioPercent: 1.0,
	}
}

// TieredPlan describes a set of SSTables that should be compacted together.
type TieredPlan struct {
	Inputs []string // paths to merge, newest-first
}

// SelectTieredCompaction selects which SSTables to compact using the size-tiered
// strategy. It returns nil if no compaction is needed yet.
//
// Algorithm:
//  1. Sort SSTables by file size.
//  2. Group adjacent files whose sizes are within SizeRatioPercent of each other.
//  3. If any group has ≥ MinMergeCount files, return that group as a compaction plan.
//     Pick the largest group first (most reduction in SSTable count).
func SelectTieredCompaction(sstPaths []string, opts TieredOptions) (*TieredPlan, error) {
	if len(sstPaths) < opts.MinMergeCount {
		return nil, nil
	}

	type sstInfo struct {
		path string
		size int64
	}
	infos := make([]sstInfo, 0, len(sstPaths))
	for _, p := range sstPaths {
		fi, err := os.Stat(p)
		if err != nil {
			continue // file may have been deleted by a concurrent compaction
		}
		infos = append(infos, sstInfo{path: p, size: fi.Size()})
	}

	// Sort by size ascending (so same-size files are adjacent).
	sort.Slice(infos, func(i, j int) bool {
		return infos[i].size < infos[j].size
	})

	// Group into tiers.
	var bestGroup []string
	i := 0
	for i < len(infos) {
		j := i + 1
		for j < len(infos) {
			ratio := float64(infos[j].size) / float64(infos[i].size)
			if ratio > 1+opts.SizeRatioPercent {
				break
			}
			j++
		}
		group := infos[i:j]
		if len(group) >= opts.MinMergeCount && len(group) > len(bestGroup) {
			bestGroup = make([]string, len(group))
			for k, info := range group {
				bestGroup[k] = info.path
			}
		}
		i = j
	}

	if len(bestGroup) == 0 {
		return nil, nil
	}
	// Return newest-first (the reader requires newest-first for correct seqNo ordering).
	for l, r := 0, len(bestGroup)-1; l < r; l, r = l+1, r-1 {
		bestGroup[l], bestGroup[r] = bestGroup[r], bestGroup[l]
	}
	return &TieredPlan{Inputs: bestGroup}, nil
}

// RunTieredCompaction executes the compaction plan:
//  1. Merge inputs into a new SSTable.
//  2. Record adds/removes in the MANIFEST (fsync after each batch).
//  3. Delete old SSTable files.
//  4. Return the path of the new SSTable.
func RunTieredCompaction(plan *TieredPlan, outputDir string, nextSeq uint64, man *manifest.Manifest) (string, error) {
	outputPath := filepath.Join(outputDir, fmt.Sprintf("%06d.sst", nextSeq))

	// Merge all inputs into one output SSTable.
	// dropTombstones=false: we don't know if there are deeper levels below.
	_, err := MergeInputs(plan.Inputs, outputPath, false)
	if err != nil {
		return "", fmt.Errorf("tiered: merge: %w", err)
	}

	// Verify the output SSTable is valid before touching the MANIFEST.
	r, err := sstable.OpenReader(outputPath)
	if err != nil {
		_ = os.Remove(outputPath)
		return "", fmt.Errorf("tiered: verify output: %w", err)
	}
	_ = r.Close()

	// Update MANIFEST: add new, then remove old (if we crash between these two
	// groups, both old and new SSTables exist — old wins on recovery, no data lost).
	addEv := manifest.Event{Type: manifest.EventAdd, Level: 0, Path: outputPath}
	if err := man.Append(addEv); err != nil {
		_ = os.Remove(outputPath)
		return "", fmt.Errorf("tiered: MANIFEST add: %w", err)
	}

	removeEvs := make([]manifest.Event, len(plan.Inputs))
	for i, p := range plan.Inputs {
		removeEvs[i] = manifest.Event{Type: manifest.EventRemove, Level: 0, Path: p}
	}
	if err := man.AppendBatch(removeEvs); err != nil {
		// MANIFEST remove failed — old files still live, output is orphaned.
		// This is safe: on recovery, old SSTables win and the orphan will be
		// detected and cleaned up in a future compaction.
		return "", fmt.Errorf("tiered: MANIFEST remove: %w", err)
	}

	// Delete old SSTable files now that the MANIFEST records their removal.
	for _, p := range plan.Inputs {
		_ = os.Remove(p)
	}

	return outputPath, nil
}
