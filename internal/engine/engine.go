// Package engine ties together the WAL, memtable, SSTables, and compaction
// into a durable key-value store implementing the LSM-tree design.
//
// Concurrency model:
//
//	Single writer — all Puts and Deletes acquire writeMu before touching the WAL
//	and memtable. This eliminates WAL ordering races without complex locking.
//
//	Many readers — GETs acquire stateMu.RLock (shared), which protects only the
//	pointers to the active memtable and SSTable list — not the data itself.
//	Multiple GETs truly run in parallel.
//
//	Background flush — when the active memtable exceeds opts.MemtableSize, the
//	engine freezes it and flushes it to an SSTable on a background goroutine.
//
//	Background compaction — after each flush, if the number of L0 SSTables
//	exceeds L0CompactThreshold, the compactor merges them into fewer, larger files.
//	Only the SSTable pointer swap requires stateMu.Lock; the actual I/O is lock-free.
package engine

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/arnavprasad/kvstore/internal/compaction"
	"github.com/arnavprasad/kvstore/internal/encoding"
	"github.com/arnavprasad/kvstore/internal/manifest"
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
	stateMu sync.RWMutex // protects mem, frozenMems, and sstReaders

	walFile    *wal.WAL
	man        *manifest.Manifest
	mem        *memtable.Memtable   // active (writable) memtable
	frozenMems []*memtable.Memtable // frozen memtables awaiting SSTable flush
	sstReaders []*sstable.Reader    // open SSTable readers, newest first

	nextSeq    atomic.Uint64 // monotonically increasing write sequence number
	nextSSTSeq atomic.Uint64 // monotonically increasing SSTable file sequence

	flushCh   chan struct{} // signals background flusher
	compactCh chan struct{} // signals background compactor
	closeCh   chan struct{}
	closeWg   sync.WaitGroup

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
		opts:      opts,
		flushCh:   make(chan struct{}, 1),
		compactCh: make(chan struct{}, 1),
		closeCh:   make(chan struct{}),
	}
	eng.mem = memtable.New(0)

	// Open or create the MANIFEST.
	manPath := filepath.Join(opts.Dir, "MANIFEST")
	man, err := manifest.Open(manPath)
	if err != nil {
		return nil, fmt.Errorf("engine: open MANIFEST: %w", err)
	}
	eng.man = man

	// Load previously flushed SSTables from MANIFEST.
	if err := eng.loadSSTs(manPath); err != nil {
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

	// Start background goroutines.
	eng.closeWg.Add(2)
	go eng.flusher()
	go eng.compactor()

	return eng, nil
}

// loadSSTs reads the MANIFEST and opens readers for each live SSTable.
func (e *Engine) loadSSTs(manPath string) error {
	live, err := manifest.LiveSet(manPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}

	maxSeq := uint64(0)
	readers := make([]*sstable.Reader, 0, len(live))
	for path, _ := range live {
		r, err := sstable.OpenReader(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue // orphaned MANIFEST entry from a crash mid-compaction
			}
			return err
		}
		readers = append(readers, r)

		var seq uint64
		fmt.Sscanf(filepath.Base(path), "%d.sst", &seq)
		if seq > maxSeq {
			maxSeq = seq
		}
	}
	e.nextSSTSeq.Store(maxSeq + 1)

	// Sort newest-first (highest sequence number first) for correct read ordering.
	for i := 0; i < len(readers)-1; i++ {
		for j := i + 1; j < len(readers); j++ {
			if readers[j].Path() > readers[i].Path() {
				readers[i], readers[j] = readers[j], readers[i]
			}
		}
	}
	e.sstReaders = readers
	return nil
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

	// 3. SSTables — size-tiered compaction allows key-range overlap between
	// SSTables, so we must check all of them and return the entry with the
	// highest sequence number (newest write wins).
	var bestVal []byte
	var bestType encoding.RecordType
	var bestSeq uint64
	found := false
	for _, r := range ssts {
		val, seq, rt, err := r.GetWithSeq(key)
		if err == sstable.ErrNotFound {
			if r.HasBloom() {
				e.m.bloomHits.Add(1)
			} else {
				e.m.bloomMisses.Add(1)
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if !found || seq > bestSeq {
			bestSeq = seq
			bestVal = val
			bestType = rt
			found = true
		}
	}
	if found {
		if bestType == encoding.RecordDelete {
			return nil, ErrKeyNotFound
		}
		return bestVal, nil
	}

	return nil, ErrKeyNotFound
}

// Exists returns true if key is present and not deleted.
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

	// Phase 2/4: scan only active memtable (Phase 5 adds proper merge iterator)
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
			// After a flush, check if compaction is needed.
			e.maybeScheduleCompaction()
		case <-e.closeCh:
			return
		}
	}
}

// doFlush freezes the active memtable and writes it to an SSTable.
func (e *Engine) doFlush() {
	e.writeMu.Lock()
	toFlush := e.mem
	newMem := memtable.New(toFlush.SeqID() + 1)

	e.stateMu.Lock()
	toFlush.Freeze()
	e.frozenMems = append(e.frozenMems, toFlush)
	e.mem = newMem
	e.stateMu.Unlock()
	e.writeMu.Unlock()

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

	r, err := sstable.OpenReader(sstPath)
	if err != nil {
		return
	}

	// Record in MANIFEST before making the SSTable visible to readers.
	if err := e.man.Append(manifest.Event{Type: manifest.EventAdd, Level: 0, Path: sstPath}); err != nil {
		_ = r.Close()
		return
	}

	e.stateMu.Lock()
	e.sstReaders = append([]*sstable.Reader{r}, e.sstReaders...)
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

// maybeScheduleCompaction signals the compactor if L0 SSTable count is high.
func (e *Engine) maybeScheduleCompaction() {
	e.stateMu.RLock()
	count := len(e.sstReaders)
	e.stateMu.RUnlock()
	if count >= e.opts.L0CompactThreshold {
		select {
		case e.compactCh <- struct{}{}:
		default:
		}
	}
}

// compactor is the background goroutine that runs size-tiered compaction.
func (e *Engine) compactor() {
	defer e.closeWg.Done()
	for {
		select {
		case <-e.compactCh:
			_ = e.doCompaction()
		case <-e.closeCh:
			return
		}
	}
}

// doCompaction runs one round of size-tiered compaction.
func (e *Engine) doCompaction() error {
	e.stateMu.RLock()
	ssts := make([]*sstable.Reader, len(e.sstReaders))
	copy(ssts, e.sstReaders)
	e.stateMu.RUnlock()

	paths := make([]string, len(ssts))
	for i, r := range ssts {
		paths[i] = r.Path()
	}

	opts := compaction.DefaultTieredOptions()
	opts.MinMergeCount = e.opts.L0CompactThreshold

	plan, err := compaction.SelectTieredCompaction(paths, opts)
	if err != nil || plan == nil {
		return err
	}

	seq := e.nextSSTSeq.Add(1) - 1
	outputPath := filepath.Join(e.opts.Dir, "sst", fmt.Sprintf("%06d.sst", seq))

	outPath, err := compaction.RunTieredCompaction(plan, filepath.Join(e.opts.Dir, "sst"), seq, e.man)
	if err != nil {
		return err
	}
	_ = outputPath // used above

	// Open reader for the new compacted SSTable.
	newReader, err := sstable.OpenReader(outPath)
	if err != nil {
		return err
	}

	// Swap the compacted SSTables out for the new one.
	// Insert the compacted output at the position of the first (newest) compacted
	// SSTable — not at the front — so that SSTables flushed DURING compaction
	// (which have newer sequence numbers) remain in front of it.
	compactedSet := make(map[string]bool, len(plan.Inputs))
	for _, p := range plan.Inputs {
		compactedSet[p] = true
	}

	e.stateMu.Lock()
	var oldReaders []*sstable.Reader
	newList := make([]*sstable.Reader, 0, len(e.sstReaders)-len(plan.Inputs)+1)
	inserted := false
	for _, r := range e.sstReaders {
		if compactedSet[r.Path()] {
			if !inserted {
				newList = append(newList, newReader) // replace first compacted with merged output
				inserted = true
			}
			oldReaders = append(oldReaders, r)
		} else {
			newList = append(newList, r)
		}
	}
	if !inserted {
		newList = append(newList, newReader)
	}
	e.sstReaders = newList
	e.stateMu.Unlock()

	for _, r := range oldReaders {
		_ = r.Close()
	}

	e.m.compactionRuns.Add(1)
	return nil
}

// Compact triggers manual compaction.
func (e *Engine) Compact() error {
	return e.doCompaction()
}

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
	if e.man != nil {
		_ = e.man.Close()
	}
	if e.walFile != nil {
		return e.walFile.Close()
	}
	return nil
}
