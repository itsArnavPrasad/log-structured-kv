package engine

import (
	"fmt"
	"io"
	"sync/atomic"
)

// Metrics is a snapshot of engine counters.
type Metrics struct {
	WriteOps            int64
	ReadOps             int64
	DeleteOps           int64
	BloomHits           int64
	BloomMisses         int64
	WALBytesWritten     int64
	SSTableBytesWritten int64
	CompactionRuns      int64
	MemtableFlushes     int64
}

// liveMetrics holds atomic counters for the hot write/read paths.
// Use sync/atomic methods — no locks on the critical path.
type liveMetrics struct {
	writeOps            atomic.Int64
	readOps             atomic.Int64
	deleteOps           atomic.Int64
	bloomHits           atomic.Int64
	bloomMisses         atomic.Int64
	walBytesWritten     atomic.Int64
	ssTableBytesWritten atomic.Int64
	compactionRuns      atomic.Int64
	memtableFlushes     atomic.Int64
}

func (m *liveMetrics) snapshot() Metrics {
	return Metrics{
		WriteOps:            m.writeOps.Load(),
		ReadOps:             m.readOps.Load(),
		DeleteOps:           m.deleteOps.Load(),
		BloomHits:           m.bloomHits.Load(),
		BloomMisses:         m.bloomMisses.Load(),
		WALBytesWritten:     m.walBytesWritten.Load(),
		SSTableBytesWritten: m.ssTableBytesWritten.Load(),
		CompactionRuns:      m.compactionRuns.Load(),
		MemtableFlushes:     m.memtableFlushes.Load(),
	}
}

func (m Metrics) Print(w io.Writer) {
	fmt.Fprintf(w, "Write ops:        %d\n", m.WriteOps)
	fmt.Fprintf(w, "Read ops:         %d\n", m.ReadOps)
	fmt.Fprintf(w, "Delete ops:       %d\n", m.DeleteOps)
	total := m.BloomHits + m.BloomMisses
	hitRate := 0.0
	if total > 0 {
		hitRate = 100.0 * float64(m.BloomHits) / float64(total)
	}
	fmt.Fprintf(w, "Bloom hits:       %d (%.1f%%)\n", m.BloomHits, hitRate)
	fmt.Fprintf(w, "Bloom misses:     %d\n", m.BloomMisses)
	fmt.Fprintf(w, "WAL bytes:        %d\n", m.WALBytesWritten)
	fmt.Fprintf(w, "SSTable bytes:    %d\n", m.SSTableBytesWritten)
	fmt.Fprintf(w, "Compaction runs:  %d\n", m.CompactionRuns)
	fmt.Fprintf(w, "Memtable flushes: %d\n", m.MemtableFlushes)
}
