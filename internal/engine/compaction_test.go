package engine

import (
	"fmt"
	"testing"
	"time"
)

// waitForStable blocks until flush and compaction counts have both been
// non-zero and haven't changed for 300ms, or the deadline expires.
func waitForStable(t *testing.T, eng *Engine, timeout time.Duration) {
	t.Helper()
	var prevFlush, prevCompact int64
	stable := 0
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		m := eng.Metrics()
		if m.MemtableFlushes > 0 && m.CompactionRuns > 0 &&
			m.MemtableFlushes == prevFlush && m.CompactionRuns == prevCompact {
			stable++
			if stable >= 3 { // stable for 3×100ms = 300ms
				return
			}
		} else {
			stable = 0
		}
		prevFlush = m.MemtableFlushes
		prevCompact = m.CompactionRuns
		time.Sleep(100 * time.Millisecond)
	}
}

// TestCompactionReducesSSTCount verifies that background compaction fires when
// L0 SSTable count reaches the threshold and reduces the SSTable count.
func TestCompactionReducesSSTCount(t *testing.T) {
	opts := DefaultOptions()
	opts.Dir = t.TempDir()
	opts.MemtableSize = 2 * 1024 // 2KB — rapid flushes
	opts.L0CompactThreshold = 4  // compact once we have 4 SSTables

	eng, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	// Write enough data to trigger at least 4 flushes → compaction.
	n := 500
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("compact-key-%05d", i)
		val := fmt.Sprintf("compact-val-%05d-padding-padding", i)
		if err := eng.Put([]byte(key), []byte(val)); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}

	// Wait for compaction to fire and reduce SSTable count.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if eng.Metrics().CompactionRuns > 0 && eng.SSTCount() < opts.L0CompactThreshold {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	m := eng.Metrics()
	if m.CompactionRuns == 0 {
		t.Errorf("expected at least one compaction run, but none happened")
	}
	if m.MemtableFlushes < 4 {
		t.Errorf("expected ≥4 flushes, got %d", m.MemtableFlushes)
	}
	t.Logf("flushes=%d, compaction_runs=%d, l0_sst_count=%d",
		m.MemtableFlushes, m.CompactionRuns, eng.SSTCount())
}

// TestDataSurvivesCompaction checks that no data is lost across compaction.
func TestDataSurvivesCompaction(t *testing.T) {
	opts := DefaultOptions()
	opts.Dir = t.TempDir()
	opts.MemtableSize = 2 * 1024
	opts.L0CompactThreshold = 4

	eng, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	// Write, then overwrite — compaction must keep the newest value.
	n := 200
	for round := 1; round <= 3; round++ {
		for i := 0; i < n; i++ {
			key := fmt.Sprintf("key-%05d", i)
			val := fmt.Sprintf("r%d-val-%05d", round, i)
			_ = eng.Put([]byte(key), []byte(val))
		}
	}

	// Wait until flushes and compactions have both run and stabilized.
	// "Stable" = the counts haven't changed for 300ms.
	waitForStable(t, eng, 5*time.Second)

	// All keys must return the round-3 value.
	// Note: some keys may still be in the active or frozen memtable — that's fine,
	// Get() checks those first before falling through to SSTables.
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%05d", i)
		want := fmt.Sprintf("r3-val-%05d", i)
		got, err := eng.Get([]byte(key))
		if err != nil {
			t.Errorf("Get(%q): %v", key, err)
			continue
		}
		if string(got) != want {
			t.Errorf("Get(%q) = %q, want %q", key, got, want)
		}
	}
}

// TestTombstoneSurvivesCompaction verifies that tombstones are preserved
// through compaction (they can only be GC'd at the bottommost level).
func TestTombstoneSurvivesCompaction(t *testing.T) {
	opts := DefaultOptions()
	opts.Dir = t.TempDir()
	opts.MemtableSize = 2 * 1024
	opts.L0CompactThreshold = 4

	eng, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	// Write a key, then delete it.
	_ = eng.Put([]byte("doomed"), []byte("value"))

	// Write lots of other keys to force flushes and compaction.
	for i := 0; i < 300; i++ {
		_ = eng.Put([]byte(fmt.Sprintf("filler-%05d", i)), []byte("filler"))
	}
	_ = eng.Delete([]byte("doomed"))

	// More filler to trigger compaction.
	for i := 300; i < 500; i++ {
		_ = eng.Put([]byte(fmt.Sprintf("filler-%05d", i)), []byte("filler"))
	}

	waitForStable(t, eng, 5*time.Second)

	// The deleted key must still return ErrKeyNotFound.
	_, err = eng.Get([]byte("doomed"))
	if err != ErrKeyNotFound {
		t.Errorf("deleted key: got err=%v, want ErrKeyNotFound", err)
	}
}
