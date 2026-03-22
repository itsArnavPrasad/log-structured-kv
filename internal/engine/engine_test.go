package engine

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func openTestEngine(t *testing.T) *Engine {
	t.Helper()
	opts := DefaultOptions()
	opts.Dir = t.TempDir()
	eng, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	return eng
}

func TestPutGet(t *testing.T) {
	eng := openTestEngine(t)

	if err := eng.Put([]byte("hello"), []byte("world")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	val, err := eng.Get([]byte("hello"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(val) != "world" {
		t.Errorf("got %q, want 'world'", val)
	}
}

func TestGetMissingKey(t *testing.T) {
	eng := openTestEngine(t)

	_, err := eng.Get([]byte("nonexistent"))
	if !errors.Is(err, ErrKeyNotFound) {
		t.Errorf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestDelete(t *testing.T) {
	eng := openTestEngine(t)

	_ = eng.Put([]byte("k"), []byte("v"))
	if err := eng.Delete([]byte("k")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	_, err := eng.Get([]byte("k"))
	if !errors.Is(err, ErrKeyNotFound) {
		t.Errorf("deleted key should return ErrKeyNotFound, got %v", err)
	}
}

func TestOverwrite(t *testing.T) {
	eng := openTestEngine(t)

	_ = eng.Put([]byte("k"), []byte("v1"))
	_ = eng.Put([]byte("k"), []byte("v2"))
	val, _ := eng.Get([]byte("k"))
	if string(val) != "v2" {
		t.Errorf("expected v2 after overwrite, got %q", val)
	}
}

func TestCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.Dir = dir

	// Write some keys
	eng, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("crash-key-%04d", i)
		val := fmt.Sprintf("crash-val-%04d", i)
		if err := eng.Put([]byte(key), []byte(val)); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	_ = eng.Close() // normal close (WAL is fsynced)

	// Reopen — simulates restart after a crash
	eng2, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer eng2.Close()

	// All written keys must be present
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("crash-key-%04d", i)
		val := fmt.Sprintf("crash-val-%04d", i)
		got, err := eng2.Get([]byte(key))
		if err != nil {
			t.Errorf("key %d missing after recovery: %v", i, err)
			continue
		}
		if string(got) != val {
			t.Errorf("key %d: got %q want %q", i, got, val)
		}
	}
}

func TestScan(t *testing.T) {
	eng := openTestEngine(t)

	for _, k := range []string{"a", "b", "c", "d", "e"} {
		_ = eng.Put([]byte(k), []byte("val-"+k))
	}
	_ = eng.Delete([]byte("c"))

	results, err := eng.Scan([]byte("a"), []byte("e"))
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	// Should return a, b, d (c is deleted, e is excluded by end bound)
	expected := []string{"a", "b", "d"}
	if len(results) != len(expected) {
		t.Fatalf("Scan returned %d results, want %d: %v", len(results), len(expected), results)
	}
	for i, r := range results {
		if string(r.Key) != expected[i] {
			t.Errorf("result %d: got %q want %q", i, r.Key, expected[i])
		}
	}
}

func TestConcurrentReads(t *testing.T) {
	eng := openTestEngine(t)

	for i := 0; i < 1000; i++ {
		_ = eng.Put([]byte(fmt.Sprintf("key-%04d", i)), []byte("val"))
	}

	var wg sync.WaitGroup
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				key := fmt.Sprintf("key-%04d", i)
				if _, err := eng.Get([]byte(key)); err != nil {
					t.Errorf("concurrent Get(%s): %v", key, err)
				}
			}
		}()
	}
	wg.Wait()
}

func TestMetrics(t *testing.T) {
	eng := openTestEngine(t)

	_ = eng.Put([]byte("k"), []byte("v"))
	_, _ = eng.Get([]byte("k"))
	_ = eng.Delete([]byte("k"))

	m := eng.Metrics()
	if m.WriteOps != 1 {
		t.Errorf("WriteOps: got %d want 1", m.WriteOps)
	}
	if m.ReadOps != 1 {
		t.Errorf("ReadOps: got %d want 1", m.ReadOps)
	}
	if m.WALBytesWritten == 0 {
		t.Errorf("WALBytesWritten should be > 0")
	}
}
