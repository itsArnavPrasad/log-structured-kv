package memtable

import (
	"sync"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

// State tracks the lifecycle of a memtable.
type State int

const (
	StateActive State = iota // accepting new writes
	StateFrozen              // read-only; being flushed to SSTable
	StateFlushed             // SSTable written; this memtable is retired
)

// Memtable wraps a Skiplist with lifecycle management.
//
// Lifecycle:
//
//	Active: Put/Get/Delete allowed. Grows until size exceeds threshold.
//	Frozen: Read-only. The engine has created a new active memtable. A background
//	        goroutine is flushing this one to an SSTable.
//	Flushed: The SSTable exists on disk. This memtable can be discarded.
//
// The engine maintains a list of frozen memtables that GETs must check in
// newest-first order before falling through to the on-disk SSTables.
type Memtable struct {
	sl    *Skiplist
	mu    sync.RWMutex
	state State
	seqID uint64 // monotonically increasing ID to order memtables
}

// New creates a new active Memtable.
func New(seqID uint64) *Memtable {
	return &Memtable{
		sl:    NewSkiplist(),
		state: StateActive,
		seqID: seqID,
	}
}

// Put inserts or updates a key. Panics if the memtable is not active.
func (m *Memtable) Put(key, value []byte, seqNo uint64) {
	m.mu.RLock()
	state := m.state
	m.mu.RUnlock()
	if state != StateActive {
		panic("memtable: Put on non-active memtable")
	}
	m.sl.Put(key, value, seqNo, encoding.RecordPut)
}

// Delete records a tombstone for key. Panics if the memtable is not active.
func (m *Memtable) Delete(key []byte, seqNo uint64) {
	m.mu.RLock()
	state := m.state
	m.mu.RUnlock()
	if state != StateActive {
		panic("memtable: Delete on non-active memtable")
	}
	m.sl.Put(key, nil, seqNo, encoding.RecordDelete)
}

// Get returns the entry for key, or nil if not present.
// Safe for concurrent use in any state.
func (m *Memtable) Get(key []byte) *Entry {
	return m.sl.Get(key)
}

// Size returns the approximate byte count of stored data.
func (m *Memtable) Size() int64 { return m.sl.Size() }

// SeqID returns this memtable's ordering ID (higher = more recent).
func (m *Memtable) SeqID() uint64 { return m.seqID }

// State returns the current lifecycle state.
func (m *Memtable) GetState() State {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state
}

// Freeze transitions the memtable from Active to Frozen.
// After this call, no further Put/Delete operations are accepted.
func (m *Memtable) Freeze() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state == StateActive {
		m.state = StateFrozen
	}
}

// MarkFlushed transitions the memtable from Frozen to Flushed.
func (m *Memtable) MarkFlushed() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = StateFlushed
}

// NewIterator returns an ordered, snapshot-based iterator starting at or after start.
func (m *Memtable) NewIterator(start []byte) *SkiplistIterator {
	return m.sl.NewIterator(start)
}
