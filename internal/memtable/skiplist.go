// Package memtable implements the in-memory sorted data structure (skiplist)
// and its thread-safe wrapper used as the active write buffer.
package memtable

import (
	"bytes"
	"math/rand"
	"sync"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

const (
	maxLevel = 16   // maximum skip list height
	skipProb = 0.25 // probability of gaining an additional level
)

// Entry is a key-value pair with associated metadata.
type Entry struct {
	Key     []byte
	Value   []byte
	SeqNo   uint64
	RecType encoding.RecordType
}

type node struct {
	entry Entry
	next  []*node // len = this node's height
}

// Skiplist is a probabilistically balanced sorted linked list.
//
// Design rationale vs. red-black tree:
//   - Same expected O(log n) for insert and search
//   - Natural sorted iteration at level 0 (crucial for SSTable flush)
//   - Simpler concurrent-reader story: readers traverse existing next pointers,
//     which are never removed (only new nodes are inserted)
//   - No rotations during insert — simpler code, easier to reason about under lock
//
// This implementation uses a single sync.RWMutex. Reads acquire RLock (shared),
// writes acquire Lock (exclusive). This allows many concurrent GET calls without
// blocking each other, while serializing against the single writer.
type Skiplist struct {
	head   *node  // sentinel with nil key, height maxLevel
	height int    // current maximum live level (1-indexed)
	mu     sync.RWMutex
	rng    *rand.Rand
	size   int64 // approximate bytes of key+value data
}

func newNode(level int, e Entry) *node {
	return &node{entry: e, next: make([]*node, level)}
}

// NewSkiplist creates an empty skiplist.
func NewSkiplist() *Skiplist {
	return &Skiplist{
		head:   newNode(maxLevel, Entry{}),
		height: 1,
		rng:    rand.New(rand.NewSource(12345)),
	}
}

// randomLevel returns a height drawn from a geometric distribution with p=skipProb.
// Expected average level: 1/(1-p) ≈ 1.33. Expected maximum over n elements: log_{1/p}(n).
func (s *Skiplist) randomLevel() int {
	h := 1
	for h < maxLevel && s.rng.Float64() < skipProb {
		h++
	}
	return h
}

// Put inserts or updates the entry for key.
// If a node with the same key exists and the new seqNo is ≥ the existing one, it wins.
func (s *Skiplist) Put(key, value []byte, seqNo uint64, recType encoding.RecordType) {
	s.mu.Lock()
	defer s.mu.Unlock()

	update := make([]*node, maxLevel)
	cur := s.head

	for i := s.height - 1; i >= 0; i-- {
		for cur.next[i] != nil && bytes.Compare(cur.next[i].entry.Key, key) < 0 {
			cur = cur.next[i]
		}
		update[i] = cur
	}

	// Exact key match? Update in place if seqNo is newer-or-equal.
	if next := update[0].next[0]; next != nil && bytes.Equal(next.entry.Key, key) {
		if seqNo >= next.entry.SeqNo {
			delta := int64(len(value)) - int64(len(next.entry.Value))
			next.entry.Value = append([]byte(nil), value...)
			next.entry.SeqNo = seqNo
			next.entry.RecType = recType
			s.size += delta
		}
		return
	}

	level := s.randomLevel()
	if level > s.height {
		for i := s.height; i < level; i++ {
			update[i] = s.head
		}
		s.height = level
	}

	n := newNode(level, Entry{
		Key:     append([]byte(nil), key...),
		Value:   append([]byte(nil), value...),
		SeqNo:   seqNo,
		RecType: recType,
	})
	for i := 0; i < level; i++ {
		n.next[i] = update[i].next[i]
		update[i].next[i] = n
	}
	s.size += int64(len(key) + len(value))
}

// Get returns a copy of the entry for key, or nil if not present.
func (s *Skiplist) Get(key []byte) *Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cur := s.head
	for i := s.height - 1; i >= 0; i-- {
		for cur.next[i] != nil && bytes.Compare(cur.next[i].entry.Key, key) < 0 {
			cur = cur.next[i]
		}
	}
	n := cur.next[0]
	if n == nil || !bytes.Equal(n.entry.Key, key) {
		return nil
	}
	e := n.entry
	e.Key = append([]byte(nil), e.Key...)
	e.Value = append([]byte(nil), e.Value...)
	return &e
}

// Size returns the approximate byte count of stored key+value data.
func (s *Skiplist) Size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size
}

// SkiplistIterator provides ordered, snapshot-based iteration.
// It captures all entries at creation time (safe for concurrent modification).
type SkiplistIterator struct {
	entries []Entry
	pos     int
}

// NewIterator returns an iterator starting at or after start.
// Passing nil for start begins at the smallest key.
func (s *Skiplist) NewIterator(start []byte) *SkiplistIterator {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var entries []Entry
	cur := s.head.next[0]
	for cur != nil {
		if start == nil || bytes.Compare(cur.entry.Key, start) >= 0 {
			e := cur.entry
			e.Key = append([]byte(nil), e.Key...)
			e.Value = append([]byte(nil), e.Value...)
			entries = append(entries, e)
		}
		cur = cur.next[0]
	}
	return &SkiplistIterator{entries: entries}
}

func (it *SkiplistIterator) Valid() bool    { return it.pos < len(it.entries) }
func (it *SkiplistIterator) Entry() *Entry  { return &it.entries[it.pos] }
func (it *SkiplistIterator) Next()          { it.pos++ }
func (it *SkiplistIterator) SeekToFirst()   { it.pos = 0 }
