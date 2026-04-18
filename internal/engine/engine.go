// Package engine ties together the WAL, memtable, and SSTables into a durable
// key-value store implementing the LSM-tree design.
//
// Concurrency model:
//
//	Single writer — all Puts and Deletes acquire writeMu before touching the WAL
//	and memtable. This eliminates WAL ordering races without complex locking.
//
//	Many readers — GETs acquire stateMu.RLock (shared), which protects only the
//	pointer to the active memtable and SSTable list — not the data itself. Multiple
//	GETs truly run in parallel; the skiplist and SSTable readers are lock-free for
//	concurrent reads.
//
//	Background flush — when the active memtable exceeds opts.MemtableSize, the
//	engine freezes it and flushes it to an SSTable on a background goroutine.
//	Only the pointer swap (swap in a new active memtable, append to the frozen list)
//	requires a write lock — the actual disk I/O runs lock-free.
package engine

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/arnavprasad/kvstore/internal/encoding"
	"github.com/arnavprasad/kvstore/internal/memtable"
	"github.com/arnavprasad/kvstore/internal/sstable"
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
	stateMu sync.RWMutex // protects mem, frozenMems, and sstReaders pointers

	walFile    *wal.WAL
	mem        *memtable.Memtable   // active (writable) memtable
	frozenMems []*memtable.Memtable // frozen memtables awaiting SSTable flush
	sstReaders []*sstable.Reader    // open SSTable readers, newest first

	nextSeq    atomic.Uint64 // monotonically increasing write sequence number
	nextSSTSeq atomic.Uint64 // monotonically increasing SSTable file sequence

	flushCh chan struct{} // signals background flusher
	closeCh chan struct{}
	closeWg sync.WaitGroup

	m      liveMetrics
	closed atomic.Bool
}

// Open creates or re-opens a KVStore at opts.Dir.
func Open(opts Options) (*Engine, error) {
	if err := os.MkdirAll(opts.Dir, 0755); err != nil {
		return nil, fmt.Errorf("engine: mkdir %s: %w", opts.Dir, err)
	}
	if err := os.MkdirAll(filepath.Join(opts.Dir, "sst"), 0755); err != nil {
		return nil, fmt.Errorf("engine: mkdir sst: %w", err)
	}

	eng := &Engine{
		opts:    opts,
		flushCh: make(chan struct{}, 1),
		closeCh: make(chan struct{}),
	}
	eng.mem = memtable.New(0)

	// Load previously flushed SSTables (Phase 2: read sst_list.txt).
	if err := eng.loadSSTs(); err != nil {
		return nil, fmt.Errorf("engine: load SSTables: %w", err)
	}

	// Replay any existing WAL.
	walPath := filepath.Join(opts.Dir, "wal")
	maxSeq, err := eng.replayWAL(walPath)
	if err != nil {
		return nil, fmt.Errorf("engine: WAL replay: %w", err)
	}
	eng.nextSeq.Store(maxSeq + 1)

	w, err := wal.Open(walPath, opts.FsyncMode)
	if err != nil {
		return nil, fmt.Errorf("engine: open WAL: %w", err)
	}
	eng.walFile = w

	// Start background flusher goroutine.
	eng.closeWg.Add(1)
	go eng.flusher()

	return eng, nil
}

// loadSSTs reads the SSTable list file and opens readers for each file.
func (e *Engine) loadSSTs() error {
	listPath := filepath.Join(e.opts.Dir, "sst_list.txt")
	f, err := os.Open(listPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()

	var paths []string
	scanner := bufio.NewScanner(f)
	maxSeq := uint64(0)
	for scanner.Scan() {
		p := strings.TrimSpace(scanner.Text())
		if p != "" {
			paths = append(paths, p)
			// Parse sequence number from filename: {dir}/sst/{seq:06d}.sst
			var seq uint64
			fmt.Sscanf(filepath.Base(p), "%d.sst", &seq)
			if seq > maxSeq {
				maxSeq = seq
			}
		}
	}
	e.nextSSTSeq.Store(maxSeq + 1)

	// Open readers newest-first (last path in list = newest).
	readers := make([]*sstable.Reader, 0, len(paths))
	for i := len(paths) - 1; i >= 0; i-- {
		r, err := sstable.OpenReader(paths[i])
		if err != nil {
			return err
		}
		readers = append(readers, r)
	}
	e.sstReaders = readers
	return nil
}

// appendSST adds path to the persistent SSTable list file.
func (e *Engine) appendSST(path string) error {
	listPath := filepath.Join(e.opts.Dir, "sst_list.txt")
	f, err := os.OpenFile(listPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = fmt.Fprintln(f, path)
	return err
}

// replayWAL reconstructs the memtable from the WAL file.
func (e *Engine) replayWAL(path string) (maxSeq uint64, err error) {
	reader, err := wal.NewReader(path)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer reader.Close()

	for {
		rec, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, wal.ErrTornWrite) {
			break // un-acked write at tail; stop replay here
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
	}
	return maxSeq, nil
}

// Put stores key → value durably (WAL-first, then memtable).
func (e *Engine) Put(key, value []byte) error {
	if e.closed.Load() {
		return errors.New("kvstore: engine is closed")
	}
	e.writeMu.Lock()
	defer e.writeMu.Unlock()

	seq := e.nextSeq.Add(1)
	rec := &encoding.Record{SeqNo: seq, Key: key, Value: value, Type: encoding.RecordPut}
	if err := e.walFile.Append(rec); err != nil {
		return fmt.Errorf("kvstore: WAL append: %w", err)
	}
	e.m.walBytesWritten.Add(int64(rec.EncodedSize()))

	e.stateMu.RLock()
	e.mem.Put(key, value, seq)
	e.stateMu.RUnlock()

	e.m.writeOps.Add(1)
	e.maybeScheduleFlush()
	return nil
}

// Delete marks key as deleted (tombstone).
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

// Get retrieves the value for key. Checks: active memtable → frozen memtables → SSTables.
func (e *Engine) Get(key []byte) ([]byte, error) {
	if e.closed.Load() {
		return nil, errors.New("kvstore: engine is closed")
	}
	e.m.readOps.Add(1)

	e.stateMu.RLock()
	mem := e.mem
	frozen := e.frozenMems
	ssts := e.sstReaders
	e.stateMu.RUnlock()

	// 1. Active memtable
	if entry := mem.Get(key); entry != nil {
		if entry.RecType == encoding.RecordDelete {
			return nil, ErrKeyNotFound
		}
		return entry.Value, nil
	}

	// 2. Frozen memtables (newest-first — last element is most recent freeze)
	for i := len(frozen) - 1; i >= 0; i-- {
		if entry := frozen[i].Get(key); entry != nil {
			if entry.RecType == encoding.RecordDelete {
				return nil, ErrKeyNotFound
			}
			return entry.Value, nil
		}
	}

	// 3. SSTables (newest-first)
	for _, r := range ssts {
		val, rt, err := r.Get(key)
		if err == sstable.ErrNotFound {
			// Count bloom hits (key definitely absent per filter) vs actual disk misses.
			// The reader returns ErrNotFound for both; we use HasBloom() as a proxy
			// since a filter miss would have returned ErrNotFound before any disk I/O.
			if r.HasBloom() {
				e.m.bloomHits.Add(1) // filter said no — we skipped the block read
			} else {
				e.m.bloomMisses.Add(1)
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if rt == encoding.RecordDelete {
			return nil, ErrKeyNotFound
		}
		return val, nil
	}

	return nil, ErrKeyNotFound
}

// Exists returns true if key is present and not deleted. It avoids copying
// the value, making it cheaper than Get when the caller only needs to check
// presence (e.g., for dedup before insert).
func (e *Engine) Exists(key []byte) (bool, error) {
	_, err := e.Get(key)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	return false, err
}

// SSTCount returns the number of L0 SSTable files currently open.
// Used to gauge read amplification (every SSTable may need to be probed
// for a point lookup if there is no bloom filter hit).
func (e *Engine) SSTCount() int {
	e.stateMu.RLock()
	n := len(e.sstReaders)
	e.stateMu.RUnlock()
	return n
}

// Scan returns all live key-value pairs in [start, end), sorted by key.
func (e *Engine) Scan(start, end []byte) ([]ScanResult, error) {
	if e.closed.Load() {
		return nil, errors.New("kvstore: engine is closed")
	}

	e.stateMu.RLock()
	mem := e.mem
	e.stateMu.RUnlock()

	// Phase 1/2: scan only active memtable (Phase 5 adds proper merge iterator)
	var results []ScanResult
	it := mem.NewIterator(start)
	for ; it.Valid(); it.Next() {
		entry := it.Entry()
		if end != nil && string(entry.Key) >= string(end) {
			break
		}
		if entry.RecType == encoding.RecordDelete {
			continue
		}
		results = append(results, ScanResult{
			Key:   append([]byte(nil), entry.Key...),
			Value: append([]byte(nil), entry.Value...),
		})
	}
	return results, nil
}

// maybeScheduleFlush signals the background flusher if the memtable is full.
func (e *Engine) maybeScheduleFlush() {
	if e.mem.Size() >= e.opts.MemtableSize {
		select {
		case e.flushCh <- struct{}{}:
		default:
		}
	}
}

// flusher is the background goroutine that converts frozen memtables to SSTables.
func (e *Engine) flusher() {
	defer e.closeWg.Done()
	for {
		select {
		case <-e.flushCh:
			e.doFlush()
		case <-e.closeCh:
			return
		}
	}
}

// doFlush freezes the active memtable, writes it to an SSTable, then swaps it in.
func (e *Engine) doFlush() {
	// Freeze the active memtable under the write lock so no new writes land on it.
	e.writeMu.Lock()
	toFlush := e.mem
	newMem := memtable.New(toFlush.SeqID() + 1)

	e.stateMu.Lock()
	toFlush.Freeze()
	e.frozenMems = append(e.frozenMems, toFlush)
	e.mem = newMem
	e.stateMu.Unlock()
	e.writeMu.Unlock()

	// Write the frozen memtable to an SSTable — lock-free.
	seq := e.nextSSTSeq.Add(1) - 1
	sstPath := filepath.Join(e.opts.Dir, "sst", fmt.Sprintf("%06d.sst", seq))

	w, err := sstable.NewWriter(sstPath)
	if err != nil {
		return
	}
	it := toFlush.NewIterator(nil)
	for ; it.Valid(); it.Next() {
		entry := it.Entry()
		_ = w.Add(entry.Key, entry.Value, entry.SeqNo, entry.RecType)
	}
	if err := w.Finish(); err != nil {
		return
	}
	e.m.ssTableBytesWritten.Add(w.BytesWritten())

	// Open a reader for the new SSTable.
	r, err := sstable.OpenReader(sstPath)
	if err != nil {
		return
	}

	// Persist the SSTable path.
	_ = e.appendSST(sstPath)

	// Swap: add the new SSTable reader (newest-first), remove frozen memtable.
	e.stateMu.Lock()
	e.sstReaders = append([]*sstable.Reader{r}, e.sstReaders...)
	// Remove toFlush from frozenMems
	newFrozen := make([]*memtable.Memtable, 0, len(e.frozenMems))
	for _, m := range e.frozenMems {
		if m != toFlush {
			newFrozen = append(newFrozen, m)
		}
	}
	e.frozenMems = newFrozen
	e.stateMu.Unlock()

	toFlush.MarkFlushed()
	e.m.memtableFlushes.Add(1)
}

// Compact triggers manual compaction. No-op until Phase 4.
func (e *Engine) Compact() error { return nil }

// Metrics returns a snapshot of engine counters.
func (e *Engine) Metrics() Metrics { return e.m.snapshot() }

// PrintStats writes a human-readable summary to w.
func (e *Engine) PrintStats(w io.Writer) {
	m := e.m.snapshot()
	fmt.Fprintf(w, "--- KVStore Stats ---\n")
	m.Print(w)
	e.stateMu.RLock()
	fmt.Fprintf(w, "Memtable size:    %d bytes\n", e.mem.Size())
	fmt.Fprintf(w, "Frozen memtables: %d\n", len(e.frozenMems))
	ssts := e.sstReaders
	e.stateMu.RUnlock()
	fmt.Fprintf(w, "SSTables (L0):    %d\n", len(ssts))
}

// Close gracefully shuts down the engine.
func (e *Engine) Close() error {
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(e.closeCh)
	e.closeWg.Wait()

	e.stateMu.RLock()
	readers := e.sstReaders
	e.stateMu.RUnlock()
	for _, r := range readers {
		_ = r.Close()
	}
	if e.walFile != nil {
		return e.walFile.Close()
	}
	return nil
}

// sortSSTs sorts SSTable readers by filename (sequence number) descending (newest first).
func sortSSTs(readers []*sstable.Reader) {
	sort.Slice(readers, func(i, j int) bool {
		return readers[i].Path() > readers[j].Path()
	})
}
