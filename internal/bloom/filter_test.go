package bloom

import (
	"fmt"
	"math"
	"testing"
)

func TestAddAndContains(t *testing.T) {
	f := New(1000, 10)
	keys := make([][]byte, 100)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("key-%05d", i))
		f.Add(keys[i])
	}
	// All inserted keys must be found.
	for _, k := range keys {
		if !f.MayContain(k) {
			t.Errorf("MayContain(%q) = false, want true", k)
		}
	}
}

func TestNoFalseNegatives(t *testing.T) {
	f := New(500, 10)
	for i := 0; i < 500; i++ {
		f.Add([]byte(fmt.Sprintf("insert-%d", i)))
	}
	for i := 0; i < 500; i++ {
		key := []byte(fmt.Sprintf("insert-%d", i))
		if !f.MayContain(key) {
			t.Errorf("false negative for %q", key)
		}
	}
}

func TestFalsePositiveRate(t *testing.T) {
	n := 10000
	bpk := 10
	f := New(n, bpk)
	for i := 0; i < n; i++ {
		f.Add([]byte(fmt.Sprintf("key-%08d", i)))
	}

	// Probe with keys known to be absent.
	fp := 0
	probes := 10000
	for i := n; i < n+probes; i++ {
		if f.MayContain([]byte(fmt.Sprintf("key-%08d", i))) {
			fp++
		}
	}
	fpr := float64(fp) / float64(probes)

	// Theoretical FPR at 10 bits/key: ~0.82%. Allow up to 5% for small-sample variance.
	if fpr > 0.05 {
		t.Errorf("FPR = %.2f%%, expected < 5%% (theoretical ~0.82%%)", fpr*100)
	}
	t.Logf("FPR at %d bits/key, k=%d: %.2f%% (%d/%d) — theoretical %.2f%%",
		bpk, f.NumProbes(), fpr*100, fp, probes, theoreticalFPR(bpk)*100)
}

func TestEncodeDecode(t *testing.T) {
	f := New(100, 10)
	for i := 0; i < 100; i++ {
		f.Add([]byte(fmt.Sprintf("enc-key-%d", i)))
	}
	data := f.Encode()
	f2, err := Decode(data)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	// All keys from the original must be found in the decoded filter.
	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("enc-key-%d", i))
		if !f2.MayContain(key) {
			t.Errorf("decoded filter: false negative for %q", key)
		}
	}
}

func TestOptimalK(t *testing.T) {
	cases := []struct {
		bpk     int
		wantK   int // approximate — allow ±1
	}{
		{6, 4},
		{8, 6},
		{10, 7},
		{12, 8},
	}
	for _, c := range cases {
		f := New(1000, c.bpk)
		k := f.NumProbes()
		if k < c.wantK-1 || k > c.wantK+1 {
			t.Errorf("at %d bits/key: k=%d, want ~%d", c.bpk, k, c.wantK)
		}
	}
}

func TestDecodeCorrupted(t *testing.T) {
	_, err := Decode([]byte{0, 1}) // too short
	if err == nil {
		t.Error("expected error on corrupted input")
	}
}

// theoreticalFPR computes the theoretical false positive rate at bits-per-key
// using optimal k.
func theoreticalFPR(bpk int) float64 {
	k := math.Round(float64(bpk) * math.Log(2))
	return math.Pow(1-math.Exp(-k/float64(bpk)), k)
}
