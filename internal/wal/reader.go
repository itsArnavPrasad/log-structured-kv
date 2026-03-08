package wal

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/arnavprasad/kvstore/internal/encoding"
)

// Reader reads records sequentially from a WAL file.
// It stops cleanly at a CRC error (torn write) or io.EOF.
type Reader struct {
	f    *os.File
	done bool
}

// NewReader opens path for sequential reading.
// Returns os.ErrNotExist if the WAL file doesn't exist yet (first startup).
func NewReader(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &Reader{f: f}, nil
}

// Next reads and returns the next record.
//   - Returns (record, nil) on success.
//   - Returns (nil, io.EOF) when the stream is cleanly exhausted.
//   - Returns (nil, ErrTornWrite) when a partial/corrupt record is found at the tail
//     (this is normal — it means the process was killed before the last fsync).
func (r *Reader) Next() (*encoding.Record, error) {
	if r.done {
		return nil, io.EOF
	}
	rec, err := encoding.Decode(r.f)
	if err != nil {
		r.done = true
		if errors.Is(err, io.EOF) {
			return nil, io.EOF
		}
		// ErrUnexpectedEOF or CRC mismatch → torn write at tail, stop replay here
		return nil, fmt.Errorf("%w: %v", ErrTornWrite, err)
	}
	return rec, nil
}

// Close closes the underlying file.
func (r *Reader) Close() error { return r.f.Close() }

// ErrTornWrite is returned when the WAL tail contains a partial or corrupt record.
// The engine treats this as "end of valid log" — the write was never acknowledged.
var ErrTornWrite = errors.New("wal: torn write at tail (record was never acknowledged)")
