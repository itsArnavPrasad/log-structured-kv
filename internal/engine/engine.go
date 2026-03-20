// Package engine ties together the WAL, memtable, and (in later phases) SSTables
// into a single durable key-value store.
//
// Concurrency model:
//
//	Single writer — all Puts and Deletes acquire writeMu before touching the WAL
//	and memtable. This eliminates WAL ordering races without complex locking.
//
//	Many readers — GETs acquire a read lock on the engine state (memtable pointer),
//	then read lock-free from the skiplist. Multiple GETs run truly in parallel.
//
//	Background compaction (Phase 4+) — holds the write lock only for the brief
//	moment it swaps the SSTable set pointer. The actual merge runs lock-free.
package engine

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/arnavprasad/kvstore/internal/encoding"
	"github.com/arnavprasad/kvstore/internal/memtable"
	"github.com/arnavprasad/kvstore/internal/wal"
)

// ErrKeyNotFound is returned by Get when the key does not exist or was deleted.
var ErrKeyNotFound = errors.New("kvstore: key not found")

// ScanResult holds one key-value pair returned by Scan.
type ScanResult struct {
	Key   []byte
	Value []byte
}

// Engine is the main storage engine.
type Engine struct {
	opts Options

	writeMu sync.Mutex   // serializes WAL writes + memtable inserts (single writer)
	stateMu sync.RWMutex // protects the active memtable pointer

	walFile *wal.WAL
	mem     *memtable.Memtable // active (writable) memtable

	nextSeq atomic.Uint64 // monotonically increasing write sequence number

	m      liveMetrics
	closed atomic.Bool
}

// Open creates or re-opens a KVStore at opts.Dir.
// If the WAL contains un-flushed records (normal startup), they are replayed
// to reconstruct the memtable — guaranteeing that all acknowledged writes survive.
func Open(opts Options) (*Engine, error) {
	if err := os.MkdirAll(opts.Dir, 0755); err != nil {
		return nil, fmt.Errorf("engine: mkdir %s: %w", opts.Dir, err)
	}

	walPath := filepath.Join(opts.Dir, "wal")

	eng := &Engine{opts: opts}
	eng.mem = memtable.New(0)

	// Replay any existing WAL before opening for new writes.
	maxSeq, err := eng.replayWAL(walPath)
	if err != nil {
		return nil, fmt.Errorf("engine: WAL replay: %w", err)
	}
	eng.nextSeq.Store(maxSeq + 1)

	// Open the WAL for appending (after replay so we don't double-read).
	w, err := wal.Open(walPath, opts.FsyncMode)
	if err != nil {
		return nil, fmt.Errorf("engine: open WAL: %w", err)
	}
	eng.walFile = w

	return eng, nil
}

// replayWAL reads all records from the WAL file and inserts them into eng.mem.
// It stops at a torn write (CRC error) at the tail — that record was never acked.
// Returns the highest sequence number seen (used to initialize nextSeq).
func (e *Engine) replayWAL(path string) (maxSeq uint64, err error) {
	reader, err := wal.NewReader(path)
	if os.IsNotExist(err) {
		return 0, nil // fresh database, no WAL yet
	}
	if err != nil {
		return 0, err
	}
	defer reader.Close()

	replayed := 0
	for {
		rec, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, wal.ErrTornWrite) {
			// A partial last write — it was never acknowledged. Stop here.
			break
		}
		if err != nil {
			return 0, err
		}

		if rec.SeqNo > maxSeq {
			maxSeq = rec.SeqNo
		}

		switch rec.Type {
		case encoding.RecordPut:
			e.mem.Put(rec.Key, rec.Value, rec.SeqNo)
		case encoding.RecordDelete:
			e.mem.Delete(rec.Key, rec.SeqNo)
		}
		replayed++
	}
	return maxSeq, nil
}

// Put stores key → value durably.
// The write is acknowledged only after the WAL record has been fsynced.
func (e *Engine) Put(key, value []byte) error {
	if e.closed.Load() {
		return errors.New("kvstore: engine is closed")
	}

	e.writeMu.Lock()
	defer e.writeMu.Unlock()

	seq := e.nextSeq.Add(1)
	rec := &encoding.Record{SeqNo: seq, Key: key, Value: value, Type: encoding.RecordPut}

	// 1. Append to WAL — blocks until fsynced (for FsyncPerWrite and GroupCommit)
	if err := e.walFile.Append(rec); err != nil {
		return fmt.Errorf("kvstore: WAL append: %w", err)
	}
	e.m.walBytesWritten.Add(int64(rec.EncodedSize()))

	// 2. Insert into memtable — now the write is queryable
	e.stateMu.RLock()
	e.mem.Put(key, value, seq)
	e.stateMu.RUnlock()

	e.m.writeOps.Add(1)
	return nil
}

// Delete marks key as deleted. The deletion is durable after this call returns.
func (e *Engine) Delete(key []byte) error {
	if e.closed.Load() {
		return errors.New("kvstore: engine is closed")
	}

	e.writeMu.Lock()
	defer e.writeMu.Unlock()

	seq := e.nextSeq.Add(1)
	rec := &encoding.Record{SeqNo: seq, Key: key, Value: nil, Type: encoding.RecordDelete}

	if err := e.walFile.Append(rec); err != nil {
		return fmt.Errorf("kvstore: WAL append: %w", err)
	}
	e.m.walBytesWritten.Add(int64(rec.EncodedSize()))

	e.stateMu.RLock()
	e.mem.Delete(key, seq)
	e.stateMu.RUnlock()

	e.m.deleteOps.Add(1)
	return nil
}

// Get retrieves the value for key.
// Returns ErrKeyNotFound if the key does not exist or was deleted.
func (e *Engine) Get(key []byte) ([]byte, error) {
	if e.closed.Load() {
		return nil, errors.New("kvstore: engine is closed")
	}

	e.m.readOps.Add(1)

	e.stateMu.RLock()
	mem := e.mem
	e.stateMu.RUnlock()

	if entry := mem.Get(key); entry != nil {
		if entry.RecType == encoding.RecordDelete {
			return nil, ErrKeyNotFound // tombstone
		}
		return entry.Value, nil
	}

	// Phase 2+: check frozen memtables and SSTables here
	return nil, ErrKeyNotFound
}

// Scan returns all live key-value pairs where start ≤ key < end, in sorted order.
// Phase 1: scans only the active memtable.
func (e *Engine) Scan(start, end []byte) ([]ScanResult, error) {
	if e.closed.Load() {
		return nil, errors.New("kvstore: engine is closed")
	}

	e.stateMu.RLock()
	mem := e.mem
	e.stateMu.RUnlock()

	var results []ScanResult
	it := mem.NewIterator(start)
	for ; it.Valid(); it.Next() {
		entry := it.Entry()
		if end != nil && string(entry.Key) >= string(end) {
			break
		}
		if entry.RecType == encoding.RecordDelete {
			continue // skip tombstones
		}
		results = append(results, ScanResult{
			Key:   append([]byte(nil), entry.Key...),
			Value: append([]byte(nil), entry.Value...),
		})
	}
	return results, nil
}

// Compact triggers a manual compaction. No-op in Phase 1; implemented in Phase 4.
func (e *Engine) Compact() error {
	return nil
}

// Metrics returns a point-in-time snapshot of engine counters.
func (e *Engine) Metrics() Metrics {
	return e.m.snapshot()
}

// PrintStats writes a human-readable metrics summary to w.
func (e *Engine) PrintStats(w io.Writer) {
	m := e.m.snapshot()
	fmt.Fprintf(w, "--- KVStore Stats ---\n")
	m.Print(w)
	fmt.Fprintf(w, "Memtable size:    %d bytes\n", e.mem.Size())
}

// Close flushes and closes the engine. Safe to call once.
func (e *Engine) Close() error {
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	if e.walFile != nil {
		return e.walFile.Close()
	}
	return nil
}
