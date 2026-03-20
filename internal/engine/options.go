package engine

import "github.com/arnavprasad/kvstore/internal/wal"

// Options configures the engine at open time.
type Options struct {
	Dir                string
	MemtableSize       int64     // bytes before flush; default 64MB
	FsyncMode          wal.FsyncMode
	BloomBitsPerKey    int    // bits per key for bloom filters; default 10 → ~1% FPR
	CompactionStrategy string // "tiered" | "leveled"; default "tiered"
	L0CompactThreshold int    // number of L0 SSTables before compaction; default 4
	DashboardPort      int    // HTTP dashboard port; default 8080
}

func DefaultOptions() Options {
	return Options{
		Dir:                "/tmp/kvstore-default",
		MemtableSize:       64 * 1024 * 1024, // 64MB
		FsyncMode:          wal.FsyncPerWrite,
		BloomBitsPerKey:    10,
		CompactionStrategy: "tiered",
		L0CompactThreshold: 4,
		DashboardPort:      8080,
	}
}
