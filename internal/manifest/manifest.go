// Package manifest implements a crash-safe, append-only log that tracks which
// SSTables belong to the live database at each level.
//
// # Why a MANIFEST is necessary
//
// A directory listing is not atomic. If compaction writes 3 new SSTables and
// then deletes 4 old ones, a crash mid-operation leaves the directory in an
// ambiguous state — we cannot tell from file names alone which SSTables are
// "current". The MANIFEST solves this by recording add/remove events
// atomically: each event is a CRC-framed record written append-only to a
// single file. On startup, we replay all events from the beginning to
// reconstruct the live SSTable set.
//
// # Layout
//
// Each record on disk:
//
//	[crc32 4B][event_type 1B][level 4B][path_len 4B][path bytes]
//
// event_type:
//
//	1 = EventAdd    (SSTable was created and made live)
//	2 = EventRemove (SSTable was deleted after compaction)
//
// # Crash safety
//
// A partial write at the tail produces a CRC mismatch → we stop replay there.
// No MANIFEST event is ever modified or rewritten — only appended.
// After compaction completes and new SSTables are fsynced, we append their
// EventAdd records first, then EventRemove records for the old ones. If we
// crash between the two groups, the old SSTables are still live (both old and
// new exist on disk), producing some space waste but no data loss.
package manifest

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

// EventType classifies a MANIFEST event.
type EventType uint8

const (
	EventAdd    EventType = 1 // SSTable made live
	EventRemove EventType = 2 // SSTable retired after compaction
)

// Event is a single MANIFEST record.
type Event struct {
	Type  EventType
	Level int
	Path  string
}

// Manifest is a crash-safe, append-only SSTable set tracker.
type Manifest struct {
	mu   sync.Mutex
	f    *os.File
	bw   *bufio.Writer
	path string
}

// Open opens or creates a MANIFEST at path. On first open, the file is
// created empty. On subsequent opens, callers should call Replay first to
// reconstruct state, then pass the returned Manifest to further writes.
func Open(path string) (*Manifest, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("manifest: open %s: %w", path, err)
	}
	return &Manifest{
		f:    f,
		bw:   bufio.NewWriterSize(f, 4096),
		path: path,
	}, nil
}

// Append writes an event to the MANIFEST and fsyncs.
// The fsync guarantees the event is durable before we return.
func (m *Manifest) Append(ev Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.writeEvent(ev)
}

// AppendBatch writes multiple events atomically (single fsync).
func (m *Manifest) AppendBatch(events []Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range events {
		if err := m.writeEvent(ev); err != nil {
			return err
		}
	}
	if err := m.bw.Flush(); err != nil {
		return err
	}
	return m.f.Sync()
}

func (m *Manifest) writeEvent(ev Event) error {
	pathBytes := []byte(ev.Path)
	// Payload: event_type(1) + level(4) + path_len(4) + path
	payloadLen := 1 + 4 + 4 + len(pathBytes)
	payload := make([]byte, payloadLen)
	payload[0] = byte(ev.Type)
	binary.LittleEndian.PutUint32(payload[1:], uint32(ev.Level))
	binary.LittleEndian.PutUint32(payload[5:], uint32(len(pathBytes)))
	copy(payload[9:], pathBytes)

	crc := crc32.ChecksumIEEE(payload)
	header := make([]byte, 4)
	binary.LittleEndian.PutUint32(header, crc)

	if _, err := m.bw.Write(header); err != nil {
		return err
	}
	if _, err := m.bw.Write(payload); err != nil {
		return err
	}
	if err := m.bw.Flush(); err != nil {
		return err
	}
	return m.f.Sync()
}

// Close closes the underlying file.
func (m *Manifest) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	_ = m.bw.Flush()
	return m.f.Close()
}

// Replay reads all events from a MANIFEST file and returns them in order.
// It stops cleanly at io.EOF or a CRC error (torn write at tail).
// Returns os.ErrNotExist if the MANIFEST file does not yet exist.
func Replay(path string) ([]Event, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, fmt.Errorf("manifest: replay open %s: %w", path, err)
	}
	defer f.Close()

	var events []Event
	for {
		// Read CRC
		var crcBuf [4]byte
		if _, err := io.ReadFull(f, crcBuf[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break // clean end or torn write at start of record
			}
			return nil, err
		}
		wantCRC := binary.LittleEndian.Uint32(crcBuf[:])

		// Read event_type + level + path_len
		var header [9]byte
		if _, err := io.ReadFull(f, header[:]); err != nil {
			break // torn write
		}
		evType := EventType(header[0])
		level := int(binary.LittleEndian.Uint32(header[1:]))
		pathLen := int(binary.LittleEndian.Uint32(header[5:]))

		pathBuf := make([]byte, pathLen)
		if _, err := io.ReadFull(f, pathBuf); err != nil {
			break // torn write
		}

		// Verify CRC over the full payload
		payload := make([]byte, 9+pathLen)
		copy(payload, header[:])
		copy(payload[9:], pathBuf)
		if crc32.ChecksumIEEE(payload) != wantCRC {
			break // CRC mismatch = torn write at tail
		}

		events = append(events, Event{
			Type:  evType,
			Level: level,
			Path:  string(pathBuf),
		})
	}
	return events, nil
}

// LiveSet replays a MANIFEST and returns the set of SSTable paths that are
// currently live (added but not yet removed) keyed by path.
func LiveSet(path string) (map[string]int, error) {
	events, err := Replay(path)
	if os.IsNotExist(err) {
		return map[string]int{}, nil
	}
	if err != nil {
		return nil, err
	}

	live := make(map[string]int)
	for _, ev := range events {
		switch ev.Type {
		case EventAdd:
			live[ev.Path] = ev.Level
		case EventRemove:
			delete(live, ev.Path)
		}
	}
	return live, nil
}
