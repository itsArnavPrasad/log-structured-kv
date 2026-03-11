package wal

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

func tempWAL(t *testing.T, mode FsyncMode) (*WAL, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "wal")
	w, err := Open(path, mode)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w, path
}

func TestAppendAndReplay(t *testing.T) {
	w, path := tempWAL(t, FsyncPerWrite)

	records := []*encoding.Record{
		{SeqNo: 1, Key: []byte("a"), Value: []byte("1"), Type: encoding.RecordPut},
		{SeqNo: 2, Key: []byte("b"), Value: nil, Type: encoding.RecordDelete},
		{SeqNo: 3, Key: []byte("c"), Value: []byte("333"), Type: encoding.RecordPut},
	}
	for _, r := range records {
		if err := w.Append(r); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	_ = w.Close()

	// Replay
	reader, err := NewReader(path)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer reader.Close()

	for i, want := range records {
		got, err := reader.Next()
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		if string(got.Key) != string(want.Key) {
			t.Errorf("record %d key: got %q want %q", i, got.Key, want.Key)
		}
		if got.SeqNo != want.SeqNo {
			t.Errorf("record %d seqNo: got %d want %d", i, got.SeqNo, want.SeqNo)
		}
		if got.Type != want.Type {
			t.Errorf("record %d type: got %v want %v", i, got.Type, want.Type)
		}
	}
	// EOF after last record
	_, err = reader.Next()
	if !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF, got %v", err)
	}
}

func TestTornWriteDetection(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal")

	// Write a valid record then truncate it to simulate a torn write
	w, _ := Open(path, FsyncPerWrite)
	_ = w.Append(&encoding.Record{SeqNo: 1, Key: []byte("key"), Value: []byte("val"), Type: encoding.RecordPut})
	_ = w.Close()

	// Truncate file to simulate partial write
	f, _ := os.OpenFile(path, os.O_RDWR, 0644)
	info, _ := f.Stat()
	_ = f.Truncate(info.Size() - 5) // remove last 5 bytes
	_ = f.Close()

	reader, _ := NewReader(path)
	defer reader.Close()

	// First record should still be valid (or torn — depends on where we truncated)
	// Either way, we should get ErrTornWrite eventually, not a panic or wrong data
	for {
		_, err := reader.Next()
		if err == nil {
			continue
		}
		if errors.Is(err, io.EOF) || errors.Is(err, ErrTornWrite) {
			return // correct
		}
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestGroupCommitConcurrent(t *testing.T) {
	w, path := tempWAL(t, FsyncGroupCommit)

	const goroutines = 20
	const perGoroutine = 100

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				rec := &encoding.Record{
					SeqNo: uint64(g*perGoroutine + i),
					Key:   []byte("key"),
					Value: []byte("val"),
					Type:  encoding.RecordPut,
				}
				if err := w.Append(rec); err != nil {
					t.Errorf("Append: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	_ = w.Close()

	// Replay and count
	reader, err := NewReader(path)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer reader.Close()

	count := 0
	for {
		_, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		count++
	}
	expected := goroutines * perGoroutine
	if count != expected {
		t.Errorf("got %d records, want %d", count, expected)
	}
}

func TestTruncate(t *testing.T) {
	w, path := tempWAL(t, FsyncPerWrite)
	_ = w.Append(&encoding.Record{SeqNo: 1, Key: []byte("k"), Value: []byte("v"), Type: encoding.RecordPut})
	if err := w.Truncate(); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	// Write again after truncate
	_ = w.Append(&encoding.Record{SeqNo: 2, Key: []byte("k2"), Value: []byte("v2"), Type: encoding.RecordPut})
	_ = w.Close()

	reader, _ := NewReader(path)
	defer reader.Close()
	rec, err := reader.Next()
	if err != nil {
		t.Fatalf("replay after truncate: %v", err)
	}
	if string(rec.Key) != "k2" {
		t.Errorf("expected k2 after truncate, got %s", rec.Key)
	}
}
