package bloom

import (
	"fmt"
	"io"
	"math"
)

// TuningRow captures the theoretical characteristics of a bloom filter at
// a specific bits-per-key setting.
type TuningRow struct {
	BitsPerKey  int
	OptimalK    int
	TheoFPR     float64 // theoretical false positive rate
	BytesPerKey float64 // storage cost per key in bytes
}

// AnalyzeTuning returns a table of bloom filter characteristics for each
// bits-per-key value in the range [minBPK, maxBPK].
func AnalyzeTuning(minBPK, maxBPK int) []TuningRow {
	rows := make([]TuningRow, 0, maxBPK-minBPK+1)
	for bpk := minBPK; bpk <= maxBPK; bpk++ {
		k := int(math.Round(float64(bpk) * math.Log(2)))
		if k < 1 {
			k = 1
		}
		rows = append(rows, TuningRow{
			BitsPerKey:  bpk,
			OptimalK:    k,
			TheoFPR:     TheoreticalFPR(bpk),
			BytesPerKey: float64(bpk) / 8.0,
		})
	}
	return rows
}

// PrintTuningTable writes an ASCII table of bloom filter tuning parameters to w.
// This is intended for use in documentation and benchmarking tools.
func PrintTuningTable(w io.Writer) {
	fmt.Fprintf(w, "%-14s %-10s %-14s %-14s\n", "bits/key", "optimal k", "FPR (%)", "bytes/key")
	fmt.Fprintf(w, "%s\n", "------------------------------------------------------")
	for _, row := range AnalyzeTuning(4, 16) {
		fmt.Fprintf(w, "%-14d %-10d %-14.4f %-14.3f\n",
			row.BitsPerKey, row.OptimalK, row.TheoFPR*100, row.BytesPerKey)
	}
}
