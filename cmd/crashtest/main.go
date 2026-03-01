package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/arnavprasad/kvstore/internal/engine"
)

func main() {
	dbPath := flag.String("db", "/tmp/crashtest-default", "database directory")
	keyCount := flag.Int("keys", 10000, "number of keys to write before crash")
	mode := flag.String("mode", "run", "run | verify")
	flag.Parse()

	switch *mode {
	case "run":
		runPhase(*dbPath, *keyCount)
	case "verify":
		verifyPhase(*dbPath, *keyCount)
	default:
		// Orchestrate: run writer, kill it, verify recovery
		orchestrate(*dbPath, *keyCount)
	}
}

func orchestrate(dbPath string, keyCount int) {
	_ = os.RemoveAll(dbPath)

	fmt.Printf("=== Crash Recovery Test ===\n")
	fmt.Printf("Writing %d keys to %s, then kill -9...\n", keyCount, dbPath)

	self, _ := os.Executable()
	cmd := exec.Command(self, "--db="+dbPath, "--keys="+strconv.Itoa(keyCount), "--mode=run")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "start writer: %v\n", err)
		os.Exit(1)
	}

	// Let it write for a bit, then kill
	time.Sleep(500 * time.Millisecond)
	_ = cmd.Process.Kill()
	_ = cmd.Wait()

	fmt.Println("Process killed. Verifying recovery...")

	cmd2 := exec.Command(self, "--db="+dbPath, "--mode=verify")
	cmd2.Stdout = os.Stdout
	cmd2.Stderr = os.Stderr
	if err := cmd2.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "verify failed: %v\n", err)
		os.Exit(1)
	}
}

func runPhase(dbPath string, keyCount int) {
	// Write acknowledged file to track what was acked
	ackedFile := filepath.Join(dbPath, "acked.txt")

	opts := engine.DefaultOptions()
	opts.Dir = dbPath
	eng, err := engine.Open(opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open: %v\n", err)
		os.Exit(1)
	}
	defer eng.Close()

	f, err := os.Create(ackedFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "acked file: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()

	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("crash-key-%08d", i)
		val := fmt.Sprintf("crash-val-%08d", i)
		if err := eng.Put([]byte(key), []byte(val)); err != nil {
			fmt.Fprintf(os.Stderr, "put %d: %v\n", i, err)
			os.Exit(1)
		}
		// Record this key as acknowledged
		fmt.Fprintf(f, "%d\n", i)
	}
}

func verifyPhase(dbPath string, keyCount int) {
	ackedFile := filepath.Join(dbPath, "acked.txt")

	// Read acknowledged keys
	data, err := os.ReadFile(ackedFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read acked: %v\n", err)
		os.Exit(1)
	}

	// Parse acknowledged indices
	ackedCount := 0
	for _, line := range splitLines(data) {
		if line != "" {
			ackedCount++
		}
	}

	// Open engine and verify all acked keys
	opts := engine.DefaultOptions()
	opts.Dir = dbPath
	eng, err := engine.Open(opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open for verify: %v\n", err)
		os.Exit(1)
	}
	defer eng.Close()

	lost := 0
	phantom := 0

	// Check every possible key up to keyCount
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("crash-key-%08d", i)
		expectedVal := fmt.Sprintf("crash-val-%08d", i)
		val, err := eng.Get([]byte(key))
		wasAcked := i < ackedCount // simplified: acked keys are 0..ackedCount-1
		if wasAcked {
			if err != nil {
				lost++
				fmt.Printf("LOST: key %s was acknowledged but missing after recovery\n", key)
			} else if string(val) != expectedVal {
				lost++
				fmt.Printf("CORRUPT: key %s has wrong value after recovery\n", key)
			}
		} else {
			if err == nil {
				phantom++
				fmt.Printf("PHANTOM: key %s was never acknowledged but appeared after recovery\n", key)
			}
		}
	}

	fmt.Printf("\n=== Recovery Results ===\n")
	fmt.Printf("Acknowledged writes: %d\n", ackedCount)
	fmt.Printf("Lost (acked but missing): %d\n", lost)
	fmt.Printf("Phantom (unacked but present): %d\n", phantom)

	if lost == 0 && phantom == 0 {
		fmt.Printf("✓ PASS: %d acknowledged writes recovered. 0 phantom writes.\n", ackedCount)
	} else {
		fmt.Printf("✗ FAIL\n")
		os.Exit(1)
	}
}

func splitLines(data []byte) []string {
	var lines []string
	start := 0
	for i, b := range data {
		if b == '\n' {
			lines = append(lines, string(data[start:i]))
			start = i + 1
		}
	}
	if start < len(data) {
		lines = append(lines, string(data[start:]))
	}
	return lines
}
