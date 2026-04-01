package sstable

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

func writeTestSSTable(t *testing.T, entries []struct{ key, val string }) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.sst")
	w, err := NewWriter(path)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	for i, e := range entries {
		if err := w.Add([]byte(e.key), []byte(e.val), uint64(i+1), encoding.RecordPut); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	return path
}

func TestWriteAndRead(t *testing.T) {
	entries := []struct{ key, val string }{
		{"apple", "a"}, {"banana", "b"}, {"cherry", "c"}, {"date", "d"},
	}
	path := writeTestSSTable(t, entries)

	r, err := OpenReader(path)
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}
	defer r.Close()

	for _, e := range entries {
		val, rt, err := r.Get([]byte(e.key))
		if err != nil {
			t.Errorf("Get(%q): %v", e.key, err)
			continue
		}
		if string(val) != e.val {
			t.Errorf("Get(%q) = %q, want %q", e.key, val, e.val)
		}
		if rt != encoding.RecordPut {
			t.Errorf("Get(%q) RecType = %v, want RecordPut", e.key, rt)
		}
	}
}

func TestGetMissing(t *testing.T) {
	path := writeTestSSTable(t, []struct{ key, val string }{{"a", "v"}})
	r, err := OpenReader(path)
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}
	defer r.Close()

	_, _, err = r.Get([]byte("zzz"))
	if err != ErrNotFound {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestTombstoneInSSTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tomb.sst")
	w, _ := NewWriter(path)
	_ = w.Add([]byte("key"), nil, 5, encoding.RecordDelete)
	_ = w.Finish()

	r, _ := OpenReader(path)
	defer r.Close()
	_, rt, err := r.Get([]byte("key"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if rt != encoding.RecordDelete {
		t.Errorf("expected RecordDelete, got %v", rt)
	}
}

func TestSortedIteration(t *testing.T) {
	var entries []struct{ key, val string }
	for i := 0; i < 50; i++ {
		entries = append(entries, struct{ key, val string }{
			fmt.Sprintf("key-%04d", i), fmt.Sprintf("val-%04d", i),
		})
	}
	path := writeTestSSTable(t, entries)

	r, _ := OpenReader(path)
	defer r.Close()

	it := r.NewIterator(nil)
	it.SeekToFirst()
	prev := []byte(nil)
	count := 0
	for ; it.Valid(); it.Next() {
		if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
			t.Errorf("out of order: %q >= %q", prev, it.Key())
		}
		prev = append([]byte(nil), it.Key()...)
		count++
	}
	if count != 50 {
		t.Errorf("iterated %d entries, want 50", count)
	}
}

func TestLargeSSTableMultipleBlocks(t *testing.T) {
	// Write enough entries to span multiple 4KB blocks
	n := 500
	var entries []struct{ key, val string }
	for i := 0; i < n; i++ {
		entries = append(entries, struct{ key, val string }{
			fmt.Sprintf("key-%06d", i),
			fmt.Sprintf("value-%06d-%s", i, bytes.Repeat([]byte("x"), 20)),
		})
	}
	path := writeTestSSTable(t, entries)

	r, err := OpenReader(path)
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}
	defer r.Close()

	// Spot check a few keys
	for _, idx := range []int{0, 100, 250, 499} {
		key := fmt.Sprintf("key-%06d", idx)
		val := fmt.Sprintf("value-%06d-%s", idx, bytes.Repeat([]byte("x"), 20))
		got, _, err := r.Get([]byte(key))
		if err != nil {
			t.Errorf("Get(%q): %v", key, err)
		} else if string(got) != val {
			t.Errorf("Get(%q) = %q, want %q", key, got, val)
		}
	}

	// Verify iteration count
	it := r.NewIterator(nil)
	it.SeekToFirst()
	count := 0
	for ; it.Valid(); it.Next() {
		count++
	}
	if count != n {
		t.Errorf("iterated %d, want %d", count, n)
	}
}

func TestBlockCRC(t *testing.T) {
	bw := &BlockWriter{}
	bw.Add([]byte("k"), []byte("v"), 1, encoding.RecordPut)
	data := bw.Finish()

	// Valid block
	if _, err := NewBlockReader(data); err != nil {
		t.Fatalf("valid block: %v", err)
	}

	// Corrupt one byte
	corrupted := append([]byte(nil), data...)
	corrupted[5] ^= 0xFF
	if _, err := NewBlockReader(corrupted); err == nil {
		t.Error("expected CRC error on corrupted block")
	}
}

func TestFooterRoundTrip(t *testing.T) {
	f := Footer{
		IndexOffset: 12345,
		IndexSize:   6789,
		BloomOffset: 0,
		BloomSize:   0,
		NumEntries:  42,
		Magic:       sstableMagic,
	}
	encoded := EncodeFooter(f)
	if len(encoded) != FooterSize {
		t.Errorf("footer size: got %d, want %d", len(encoded), FooterSize)
	}
	decoded, err := DecodeFooter(encoded)
	if err != nil {
		t.Fatalf("DecodeFooter: %v", err)
	}
	if decoded != f {
		t.Errorf("footer mismatch: got %+v, want %+v", decoded, f)
	}
}
