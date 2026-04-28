package compaction

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/arnavprasad/kvstore/internal/encoding"
	"github.com/arnavprasad/kvstore/internal/sstable"
)

func writeSST(t *testing.T, dir, name string, entries []entry) string {
	t.Helper()
	path := filepath.Join(dir, name)
	w, err := sstable.NewWriter(path)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	for _, e := range entries {
		if err := w.Add([]byte(e.key), []byte(e.val), e.seq, e.rt); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	return path
}

type entry struct {
	key, val string
	seq      uint64
	rt       encoding.RecordType
}

func TestMergeInputsBasic(t *testing.T) {
	dir := t.TempDir()

	// SST A: keys a, b, c (older, seq 1-3)
	pathA := writeSST(t, dir, "a.sst", []entry{
		{"a", "a-old", 1, encoding.RecordPut},
		{"b", "b-val", 2, encoding.RecordPut},
		{"c", "c-val", 3, encoding.RecordPut},
	})

	// SST B: keys a (newer), d (newer, seq 4-5) — inputs[0] is newest
	pathB := writeSST(t, dir, "b.sst", []entry{
		{"a", "a-new", 4, encoding.RecordPut},
		{"d", "d-val", 5, encoding.RecordPut},
	})

	outPath := filepath.Join(dir, "out.sst")
	// B is newer (index 0)
	n, err := MergeInputs([]string{pathB, pathA}, outPath, false)
	if err != nil {
		t.Fatalf("MergeInputs: %v", err)
	}
	if n != 4 { // a(new), b, c, d
		t.Errorf("written = %d, want 4", n)
	}

	r, _ := sstable.OpenReader(outPath)
	defer r.Close()

	// 'a' should have the new value
	val, _, err := r.Get([]byte("a"))
	if err != nil || string(val) != "a-new" {
		t.Errorf("a: got %q err=%v, want a-new", val, err)
	}
	// b, c, d must be present
	for _, key := range []string{"b", "c", "d"} {
		if _, _, err := r.Get([]byte(key)); err != nil {
			t.Errorf("key %q missing: %v", key, err)
		}
	}
}

func TestTombstoneDroppedAtBottom(t *testing.T) {
	dir := t.TempDir()
	// A SST with a tombstone
	path := writeSST(t, dir, "tomb.sst", []entry{
		{"alive", "v", 1, encoding.RecordPut},
		{"dead", "", 2, encoding.RecordDelete},
	})
	out := filepath.Join(dir, "out.sst")
	n, err := MergeInputs([]string{path}, out, true) // dropTombstones=true
	if err != nil {
		t.Fatalf("MergeInputs: %v", err)
	}
	if n != 1 { // only "alive" — "dead" tombstone is dropped
		t.Errorf("written = %d, want 1", n)
	}
	r, _ := sstable.OpenReader(out)
	defer r.Close()
	if _, _, err := r.Get([]byte("dead")); err == nil {
		t.Error("tombstone key should have been dropped")
	}
	if v, _, err := r.Get([]byte("alive")); err != nil || string(v) != "v" {
		t.Errorf("alive key: got %q, err=%v", v, err)
	}
}

func TestTombstoneKeptWhenNotBottom(t *testing.T) {
	dir := t.TempDir()
	path := writeSST(t, dir, "tomb.sst", []entry{
		{"dead", "", 2, encoding.RecordDelete},
	})
	out := filepath.Join(dir, "out.sst")
	n, err := MergeInputs([]string{path}, out, false) // dropTombstones=false
	if err != nil {
		t.Fatalf("MergeInputs: %v", err)
	}
	if n != 1 { // tombstone is preserved
		t.Errorf("written = %d, want 1", n)
	}
	r, _ := sstable.OpenReader(out)
	defer r.Close()
	_, rt, err := r.Get([]byte("dead"))
	if err != nil || rt != encoding.RecordDelete {
		t.Errorf("tombstone should be kept: err=%v rt=%v", err, rt)
	}
}

func TestSelectTieredCompaction(t *testing.T) {
	dir := t.TempDir()
	opts := TieredOptions{MinMergeCount: 4, SizeRatioPercent: 1.0}

	// Write 5 small SSTables of similar size — should trigger compaction.
	var paths []string
	for i := 0; i < 5; i++ {
		entries := []entry{}
		for j := 0; j < 10; j++ {
			entries = append(entries, entry{
				fmt.Sprintf("key-%d-%02d", i, j), "val", uint64(i*10 + j), encoding.RecordPut,
			})
		}
		paths = append(paths, writeSST(t, dir, fmt.Sprintf("%d.sst", i), entries))
	}

	plan, err := SelectTieredCompaction(paths, opts)
	if err != nil {
		t.Fatalf("SelectTieredCompaction: %v", err)
	}
	if plan == nil {
		t.Fatal("expected a compaction plan, got nil")
	}
	if len(plan.Inputs) < opts.MinMergeCount {
		t.Errorf("plan.Inputs = %d files, want ≥ %d", len(plan.Inputs), opts.MinMergeCount)
	}
}

func TestSelectTieredNoCompactionNeeded(t *testing.T) {
	dir := t.TempDir()
	opts := TieredOptions{MinMergeCount: 4, SizeRatioPercent: 1.0}

	// Write only 2 SSTables — below MinMergeCount.
	var paths []string
	for i := 0; i < 2; i++ {
		paths = append(paths, writeSST(t, dir, fmt.Sprintf("%d.sst", i), []entry{
			{fmt.Sprintf("key-%d", i), "val", uint64(i), encoding.RecordPut},
		}))
	}

	plan, err := SelectTieredCompaction(paths, opts)
	if err != nil {
		t.Fatalf("SelectTieredCompaction: %v", err)
	}
	if plan != nil {
		t.Errorf("expected no compaction plan, got %+v", plan)
	}
}
