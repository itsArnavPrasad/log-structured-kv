package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"time"

	"github.com/arnavprasad/kvstore/internal/engine"
)

func main() {
	dbPath := flag.String("db", "/tmp/bench-default", "database directory")
	duration := flag.Duration("duration", 30*time.Second, "benchmark duration")
	mode := flag.String("mode", "mixed", "benchmark mode: write, read, mixed, bloom-comparison, amplification")
	keys := flag.Int("keys", 100000, "number of keys for non-timed modes")
	compaction := flag.String("compaction", "tiered", "compaction strategy: tiered, leveled")
	flag.Parse()

	opts := engine.DefaultOptions()
	opts.Dir = *dbPath
	opts.CompactionStrategy = *compaction

	eng, err := engine.Open(opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open: %v\n", err)
		os.Exit(1)
	}
	defer eng.Close()

	switch *mode {
	case "write":
		benchWrite(eng, *duration)
	case "read":
		benchRead(eng, *keys, *duration)
	case "mixed":
		benchMixed(eng, *duration)
	case "bloom-comparison":
		benchBloomComparison(eng, *keys)
	case "amplification":
		benchAmplification(eng, *duration)
	default:
		fmt.Fprintf(os.Stderr, "unknown mode: %s\n", *mode)
		os.Exit(1)
	}
}

func benchWrite(eng *engine.Engine, dur time.Duration) {
	fmt.Printf("Write benchmark: %s\n", dur)
	count := 0
	start := time.Now()
	for time.Since(start) < dur {
		key := fmt.Sprintf("key-%08d", count)
		val := fmt.Sprintf("value-%08d-%s", count, randomString(64))
		if err := eng.Put([]byte(key), []byte(val)); err != nil {
			fmt.Fprintf(os.Stderr, "put: %v\n", err)
			return
		}
		count++
	}
	elapsed := time.Since(start)
	fmt.Printf("Wrote %d keys in %v = %.0f ops/sec\n", count, elapsed, float64(count)/elapsed.Seconds())
}

func benchRead(eng *engine.Engine, keyCount int, dur time.Duration) {
	fmt.Printf("Seeding %d keys...\n", keyCount)
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("key-%08d", i)
		val := fmt.Sprintf("value-%08d", i)
		if err := eng.Put([]byte(key), []byte(val)); err != nil {
			fmt.Fprintf(os.Stderr, "put: %v\n", err)
			return
		}
	}
	fmt.Printf("Read benchmark: %s\n", dur)
	count := 0
	start := time.Now()
	for time.Since(start) < dur {
		key := fmt.Sprintf("key-%08d", rand.Intn(keyCount))
		if _, err := eng.Get([]byte(key)); err != nil {
			// key not found is fine
		}
		count++
	}
	elapsed := time.Since(start)
	fmt.Printf("Read %d keys in %v = %.0f ops/sec\n", count, elapsed, float64(count)/elapsed.Seconds())
}

func benchMixed(eng *engine.Engine, dur time.Duration) {
	fmt.Printf("Mixed benchmark (80%% read, 20%% write): %s\n", dur)
	written := 0
	reads, writes := 0, 0
	start := time.Now()
	for time.Since(start) < dur {
		if rand.Intn(10) < 2 || written == 0 {
			key := fmt.Sprintf("key-%08d", written)
			val := fmt.Sprintf("value-%08d", written)
			_ = eng.Put([]byte(key), []byte(val))
			written++
			writes++
		} else {
			key := fmt.Sprintf("key-%08d", rand.Intn(written))
			_, _ = eng.Get([]byte(key))
			reads++
		}
	}
	elapsed := time.Since(start)
	total := reads + writes
	fmt.Printf("Mixed: %d ops in %v = %.0f ops/sec (%d reads, %d writes)\n",
		total, elapsed, float64(total)/elapsed.Seconds(), reads, writes)
}

func benchBloomComparison(eng *engine.Engine, keyCount int) {
	fmt.Printf("Bloom filter comparison: %d keys\n", keyCount)
	// Seeding
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("exists-%08d", i)
		_ = eng.Put([]byte(key), []byte("val"))
	}
	// Read keys that don't exist (worst case for read amp without bloom)
	count := 10000
	start := time.Now()
	for i := 0; i < count; i++ {
		_, _ = eng.Get([]byte(fmt.Sprintf("missing-%08d", i)))
	}
	elapsed := time.Since(start)
	stats := eng.Metrics()
	fmt.Printf("Bloom ON:  %d negative lookups in %v = %.2f ms/op\n", count, elapsed, float64(elapsed.Milliseconds())/float64(count))
	fmt.Printf("Bloom hits: %d, misses: %d, hit rate: %.1f%%\n",
		stats.BloomHits, stats.BloomMisses,
		100*float64(stats.BloomHits)/float64(stats.BloomHits+stats.BloomMisses+1))
}

func benchAmplification(eng *engine.Engine, dur time.Duration) {
	fmt.Printf("Amplification benchmark: %s\n", dur)
	count := 0
	start := time.Now()
	for time.Since(start) < dur {
		key := fmt.Sprintf("key-%08d", count%50000) // reuse keys to cause overwrites
		_ = eng.Put([]byte(key), []byte(randomString(128)))
		count++
	}
	m := eng.Metrics()
	fmt.Printf("Writes: %d, WAL bytes: %d, SSTable bytes: %d\n", count, m.WALBytesWritten, m.SSTableBytesWritten)
	if m.WALBytesWritten > 0 {
		userBytes := int64(count) * (8 + 128 + 4) // approx key+val+overhead
		fmt.Printf("Write amplification: %.2fx\n", float64(m.SSTableBytesWritten)/float64(userBytes))
	}
}

func randomString(n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyz"
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return string(b)
}
