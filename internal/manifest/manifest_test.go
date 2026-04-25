package manifest

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAppendAndReplay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "MANIFEST")

	m, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	events := []Event{
		{Type: EventAdd, Level: 0, Path: "sst/000001.sst"},
		{Type: EventAdd, Level: 0, Path: "sst/000002.sst"},
		{Type: EventAdd, Level: 1, Path: "sst/000003.sst"},
		{Type: EventRemove, Level: 0, Path: "sst/000001.sst"},
	}
	for _, ev := range events {
		if err := m.Append(ev); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	_ = m.Close()

	// Replay and verify
	replayed, err := Replay(path)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if len(replayed) != len(events) {
		t.Fatalf("Replay: got %d events, want %d", len(replayed), len(events))
	}
	for i, ev := range events {
		if replayed[i] != ev {
			t.Errorf("event[%d]: got %+v, want %+v", i, replayed[i], ev)
		}
	}
}

func TestLiveSet(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "MANIFEST")

	m, _ := Open(path)
	_ = m.Append(Event{EventAdd, 0, "a.sst"})
	_ = m.Append(Event{EventAdd, 0, "b.sst"})
	_ = m.Append(Event{EventAdd, 1, "c.sst"})
	_ = m.Append(Event{EventRemove, 0, "a.sst"})
	_ = m.Close()

	live, err := LiveSet(path)
	if err != nil {
		t.Fatalf("LiveSet: %v", err)
	}
	if _, ok := live["a.sst"]; ok {
		t.Error("a.sst should be removed")
	}
	if live["b.sst"] != 0 {
		t.Errorf("b.sst should be at level 0, got %d", live["b.sst"])
	}
	if live["c.sst"] != 1 {
		t.Errorf("c.sst should be at level 1, got %d", live["c.sst"])
	}
}

func TestReplayMissingFile(t *testing.T) {
	_, err := Replay("/nonexistent/MANIFEST")
	if !os.IsNotExist(err) {
		t.Errorf("expected os.ErrNotExist, got %v", err)
	}
}

func TestAppendBatch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "MANIFEST")

	m, _ := Open(path)
	events := []Event{
		{EventAdd, 0, "x.sst"},
		{EventAdd, 0, "y.sst"},
		{EventRemove, 0, "x.sst"},
	}
	if err := m.AppendBatch(events); err != nil {
		t.Fatalf("AppendBatch: %v", err)
	}
	_ = m.Close()

	live, _ := LiveSet(path)
	if _, ok := live["x.sst"]; ok {
		t.Error("x.sst should be removed")
	}
	if _, ok := live["y.sst"]; !ok {
		t.Error("y.sst should be live")
	}
}

func TestCorruptedTailIgnored(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "MANIFEST")

	m, _ := Open(path)
	_ = m.Append(Event{EventAdd, 0, "good.sst"})
	_ = m.Close()

	// Append garbage to simulate a torn write at the tail.
	f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0644)
	_, _ = f.Write([]byte{0xFF, 0xFE, 0xFD, 0xFC, 0xAB, 0xCD}) // garbage
	_ = f.Close()

	// Replay should still return the valid event and stop at the garbage.
	events, err := Replay(path)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if len(events) != 1 || events[0].Path != "good.sst" {
		t.Errorf("expected 1 valid event, got %v", events)
	}
}
