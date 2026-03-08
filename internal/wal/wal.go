// Package wal implements the Write-Ahead Log — the durability backbone of the engine.
//
// Every acknowledged Put/Delete first lands here. On crash, the engine replays
// this file to reconstruct the memtable. Three fsync modes trade durability for
// throughput:
//
//   - FsyncPerWrite   — fsync after every record (safest, ~10k ops/s on HDD)
//   - FsyncGroupCommit — batch many writes, one fsync (balanced; industrial default)
//   - FsyncPeriodic   — fsync every few ms (fastest; tiny window of potential loss)
package wal

import (
	"bufio"
	"os"
	"sync"
	"time"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

// FsyncMode controls when the WAL fsyncs to durable storage.
type FsyncMode int

const (
	FsyncPerWrite    FsyncMode = 0 // fsync after every append
	FsyncGroupCommit FsyncMode = 1 // batch; single fsync per batch
	FsyncPeriodic    FsyncMode = 2 // fsync on a timer (slight durability risk)
)

// WAL is an append-only, CRC-framed write-ahead log.
// All exported methods are safe for concurrent use.
type WAL struct {
	mu     sync.Mutex
	file   *os.File
	bw     *bufio.Writer
	mode   FsyncMode
	path   string
	closed bool

	// group commit fields — only populated when mode == FsyncGroupCommit
	gcCh    chan *gcReq
	gcDone  chan struct{}
	gcClose chan struct{}
	gcWg    sync.WaitGroup
}

type gcReq struct {
	rec  *encoding.Record
	done chan error
}

// Open opens (or creates) the WAL at path with the given fsync mode.
// The directory containing path must already exist.
func Open(path string, mode FsyncMode) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	w := &WAL{
		file: f,
		bw:   bufio.NewWriterSize(f, 256*1024),
		mode: mode,
		path: path,
	}
	if mode == FsyncGroupCommit {
		w.gcCh = make(chan *gcReq, 512)
		w.gcClose = make(chan struct{})
		w.gcWg.Add(1)
		go w.groupCommitWorker()
	}
	return w, nil
}

// Append durably records rec into the WAL.
// For FsyncPerWrite and FsyncGroupCommit, Append returns only after the data
// has been fsynced — the caller may treat a nil error as an acknowledgment.
func (w *WAL) Append(rec *encoding.Record) error {
	switch w.mode {
	case FsyncGroupCommit:
		req := &gcReq{rec: rec, done: make(chan error, 1)}
		w.gcCh <- req
		return <-req.done
	default: // FsyncPerWrite and FsyncPeriodic share the same write path
		w.mu.Lock()
		defer w.mu.Unlock()
		if err := rec.Encode(w.bw); err != nil {
			return err
		}
		if err := w.bw.Flush(); err != nil {
			return err
		}
		if w.mode == FsyncPerWrite {
			return w.file.Sync()
		}
		return nil
	}
}

// groupCommitWorker collects pending writes, encodes them in a batch, and fsyncs once.
// This is the heart of the group commit optimization:
//
//	N writes arrive → encode all to the buffer → one Flush → one Sync
//	Each writer blocked on req.done unblocks with the same error.
func (w *WAL) groupCommitWorker() {
	defer w.gcWg.Done()
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()

	var pending []*gcReq

	flush := func() {
		if len(pending) == 0 {
			return
		}
		w.mu.Lock()
		var batchErr error
		for _, r := range pending {
			if batchErr == nil {
				batchErr = r.rec.Encode(w.bw)
			}
		}
		if batchErr == nil {
			batchErr = w.bw.Flush()
		}
		if batchErr == nil {
			batchErr = w.file.Sync()
		}
		w.mu.Unlock()
		for _, r := range pending {
			r.done <- batchErr
		}
		pending = pending[:0]
	}

	for {
		select {
		case req := <-w.gcCh:
			pending = append(pending, req)
			// Drain all immediately available requests before fsyncing — this is
			// the key group commit trick: the longer the queue, the bigger the batch.
		drain:
			for {
				select {
				case r := <-w.gcCh:
					pending = append(pending, r)
				default:
					break drain
				}
			}
			flush()
		case <-ticker.C:
			flush()
		case <-w.gcClose:
			flush()
			return
		}
	}
}

// Sync explicitly fsyncs the WAL. Used by tests and periodic flush mode.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.bw.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

// Truncate clears the WAL file content, retaining the file descriptor.
// Called by the engine after a memtable has been safely flushed to an SSTable —
// we no longer need to replay those records on the next startup.
func (w *WAL) Truncate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.bw.Reset(w.file)
	if err := w.file.Truncate(0); err != nil {
		return err
	}
	_, err := w.file.Seek(0, 0)
	return err
}

// Close flushes, fsyncs, and closes the WAL. Safe to call once.
func (w *WAL) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.mu.Unlock()

	if w.mode == FsyncGroupCommit {
		close(w.gcClose)
		w.gcWg.Wait()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.bw.Flush()
	_ = w.file.Sync()
	return w.file.Close()
}

// Path returns the file path of this WAL.
func (w *WAL) Path() string { return w.path }
