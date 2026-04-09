package engine

import (
	"fmt"
	"testing"
	"time"
)

// TestFlushAndSSTableRead verifies that when the memtable exceeds its size
// threshold, it gets flushed to an SSTable and the data is readable from disk.
func TestFlushAndSSTableRead(t *testing.T) {
	opts := DefaultOptions()
	opts.Dir = t.TempDir()
	opts.MemtableSize = 4 * 1024 // 4KB — forces a flush after a handful of writes

	eng, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Write enough data to trigger at least one flush.
	n := 200
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("flush-key-%05d", i)
		val := fmt.Sprintf("flush-val-%05d-%s", i, "padding-padding-padding")
		if err := eng.Put([]byte(key), []byte(val)); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}

	// Give the background flusher time to run.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		m := eng.Metrics()
		if m.MemtableFlushes > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if eng.Metrics().MemtableFlushes == 0 {
		t.Fatal("expected at least one memtable flush but none happened within 3s")
	}

	// All keys must be readable (some from memtable, some from SSTable).
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("flush-key-%05d", i)
		val := fmt.Sprintf("flush-val-%05d-%s", i, "padding-padding-padding")
		got, err := eng.Get([]byte(key))
		if err != nil {
			t.Errorf("Get(%q) after flush: %v", key, err)
			continue
		}
		if string(got) != val {
			t.Errorf("Get(%q) = %q, want %q", key, got, val)
		}
	}

	_ = eng.Close()
}

// TestFlushPersistence reopens the engine after a flush and verifies that
// SSTable data survives restart (not just WAL replay).
func TestFlushPersistence(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.Dir = dir
	opts.MemtableSize = 4 * 1024

	// First session: write and flush.
	eng1, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	n := 150
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("persist-key-%05d", i)
		val := fmt.Sprintf("persist-val-%05d", i)
		_ = eng1.Put([]byte(key), []byte(val))
	}

	// Wait for flush.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if eng1.Metrics().MemtableFlushes > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	_ = eng1.Close()

	// Second session: reopen, should load SSTable and find keys.
	eng2, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer eng2.Close()

	for i := 0; i < n; i++ {
		key := fmt.Sprintf("persist-key-%05d", i)
		val := fmt.Sprintf("persist-val-%05d", i)
		got, err := eng2.Get([]byte(key))
		if err != nil {
			t.Errorf("key %d missing after reopen: %v", i, err)
			continue
		}
		if string(got) != val {
			t.Errorf("key %d: got %q, want %q", i, got, val)
		}
	}
}

// TestMultiSSTableRead exercises the newest-first SSTable read ordering
// when multiple flushes have produced multiple L0 SSTable files.
func TestMultiSSTableRead(t *testing.T) {
	opts := DefaultOptions()
	opts.Dir = t.TempDir()
	opts.MemtableSize = 2 * 1024 // 2KB — rapid flushes

	eng, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	// Write 3 rounds of keys, each round overwriting some from the previous.
	for round := 1; round <= 3; round++ {
		for i := 0; i < 80; i++ {
			key := fmt.Sprintf("multi-key-%03d", i)
			val := fmt.Sprintf("round-%d-val-%03d", round, i)
			_ = eng.Put([]byte(key), []byte(val))
		}
		// Let the flusher run between rounds.
		time.Sleep(100 * time.Millisecond)
	}

	// Wait for all pending flushes.
	deadline := time.Now().Add(3 * time.Second)
	prevFlushes := int64(-1)
	for time.Now().Before(deadline) {
		f := eng.Metrics().MemtableFlushes
		if f > 0 && f == prevFlushes {
			break // stable — no more flushes happening
		}
		prevFlushes = f
		time.Sleep(100 * time.Millisecond)
	}

	// Each key should return the value from the most recent round (round 3).
	for i := 0; i < 80; i++ {
		key := fmt.Sprintf("multi-key-%03d", i)
		want := fmt.Sprintf("round-3-val-%03d", i)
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
