package memtable

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

// -- Skiplist tests --

func TestSkiplistPutGet(t *testing.T) {
	sl := NewSkiplist()
	sl.Put([]byte("banana"), []byte("b"), 1, encoding.RecordPut)
	sl.Put([]byte("apple"), []byte("a"), 2, encoding.RecordPut)
	sl.Put([]byte("cherry"), []byte("c"), 3, encoding.RecordPut)

	for _, tc := range []struct{ key, val string }{
		{"apple", "a"}, {"banana", "b"}, {"cherry", "c"},
	} {
		e := sl.Get([]byte(tc.key))
		if e == nil {
			t.Fatalf("Get(%q): not found", tc.key)
		}
		if string(e.Value) != tc.val {
			t.Errorf("Get(%q): got %q want %q", tc.key, e.Value, tc.val)
		}
	}
}

func TestSkiplistMissing(t *testing.T) {
	sl := NewSkiplist()
	sl.Put([]byte("exists"), []byte("val"), 1, encoding.RecordPut)
	if e := sl.Get([]byte("missing")); e != nil {
		t.Errorf("expected nil for missing key, got %v", e)
	}
}

func TestSkiplistUpdate(t *testing.T) {
	sl := NewSkiplist()
	sl.Put([]byte("k"), []byte("old"), 1, encoding.RecordPut)
	sl.Put([]byte("k"), []byte("new"), 2, encoding.RecordPut)
	e := sl.Get([]byte("k"))
	if string(e.Value) != "new" {
		t.Errorf("expected updated value 'new', got %q", e.Value)
	}
	if e.SeqNo != 2 {
		t.Errorf("expected seqNo 2, got %d", e.SeqNo)
	}
}

func TestSkiplistOlderWriteDoesNotOverwrite(t *testing.T) {
	sl := NewSkiplist()
	sl.Put([]byte("k"), []byte("new"), 10, encoding.RecordPut)
	sl.Put([]byte("k"), []byte("old"), 5, encoding.RecordPut) // older seq, should be ignored
	e := sl.Get([]byte("k"))
	if string(e.Value) != "new" {
		t.Errorf("older write should not overwrite newer: got %q", e.Value)
	}
}

func TestSkiplistTombstone(t *testing.T) {
	sl := NewSkiplist()
	sl.Put([]byte("k"), []byte("val"), 1, encoding.RecordPut)
	sl.Put([]byte("k"), nil, 2, encoding.RecordDelete)
	e := sl.Get([]byte("k"))
	if e == nil {
		t.Fatal("tombstone should be retrievable")
	}
	if e.RecType != encoding.RecordDelete {
		t.Errorf("expected RecordDelete, got %v", e.RecType)
	}
}

func TestSkiplistSortedIteration(t *testing.T) {
	sl := NewSkiplist()
	keys := []string{"dog", "cat", "ant", "bee", "elk"}
	for i, k := range keys {
		sl.Put([]byte(k), []byte(fmt.Sprintf("%d", i)), uint64(i), encoding.RecordPut)
	}

	it := sl.NewIterator(nil)
	prev := []byte(nil)
	count := 0
	for ; it.Valid(); it.Next() {
		cur := it.Entry().Key
		if prev != nil && bytes.Compare(prev, cur) >= 0 {
			t.Errorf("out-of-order: %q >= %q", prev, cur)
		}
		prev = cur
		count++
	}
	if count != len(keys) {
		t.Errorf("expected %d entries, got %d", len(keys), count)
	}
}

func TestSkiplistConcurrentReads(t *testing.T) {
	sl := NewSkiplist()
	for i := 0; i < 1000; i++ {
		sl.Put([]byte(fmt.Sprintf("key-%04d", i)), []byte("val"), uint64(i), encoding.RecordPut)
	}

	var wg sync.WaitGroup
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				key := fmt.Sprintf("key-%04d", i)
				e := sl.Get([]byte(key))
				if e == nil {
					t.Errorf("concurrent Get(%q) returned nil", key)
				}
			}
		}()
	}
	wg.Wait()
}

// -- Memtable tests --

func TestMemtablePutGetDelete(t *testing.T) {
	m := New(1)
	m.Put([]byte("hello"), []byte("world"), 1)
	e := m.Get([]byte("hello"))
	if e == nil || string(e.Value) != "world" {
		t.Fatalf("Get after Put failed")
	}

	m.Delete([]byte("hello"), 2)
	e = m.Get([]byte("hello"))
	if e == nil || e.RecType != encoding.RecordDelete {
		t.Fatalf("expected tombstone after Delete")
	}
}

func TestMemtableFreeze(t *testing.T) {
	m := New(1)
	m.Put([]byte("k"), []byte("v"), 1)
	m.Freeze()

	if m.GetState() != StateFrozen {
		t.Errorf("expected StateFrozen, got %v", m.GetState())
	}

	defer func() {
		if r := recover(); r == nil {
			t.Error("Put on frozen memtable should panic")
		}
	}()
	m.Put([]byte("k2"), []byte("v2"), 2)
}

func TestMemtableIteratorOrdered(t *testing.T) {
	m := New(1)
	m.Put([]byte("z"), []byte("last"), 1)
	m.Put([]byte("a"), []byte("first"), 2)
	m.Put([]byte("m"), []byte("mid"), 3)

	it := m.NewIterator(nil)
	var keys []string
	for ; it.Valid(); it.Next() {
		keys = append(keys, string(it.Entry().Key))
	}

	expected := []string{"a", "m", "z"}
	for i, k := range expected {
		if i >= len(keys) || keys[i] != k {
			t.Errorf("position %d: got %v want %s", i, keys, expected)
			break
		}
	}
}
