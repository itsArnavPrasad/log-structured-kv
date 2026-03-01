package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/arnavprasad/kvstore/internal/engine"
)

func main() {
	dbPath := flag.String("db", "/tmp/kvstore-default", "path to the KVStore database directory")
	dashboard := flag.Bool("dashboard", false, "start the web dashboard on :8080")
	flag.Parse()

	opts := engine.DefaultOptions()
	opts.Dir = *dbPath

	eng, err := engine.Open(opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open: %v\n", err)
		os.Exit(1)
	}
	defer eng.Close()

	if *dashboard {
		fmt.Println("Dashboard not yet implemented. Coming in Phase 7.")
	}

	fmt.Printf("KVStore opened at %s\nCommands: put <key> <val>, get <key>, delete <key>, scan <start> <end>, stats, compact, quit\n", *dbPath)
	repl(eng)
}

func repl(eng *engine.Engine) {
	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.Fields(line)
		cmd := parts[0]
		switch cmd {
		case "put":
			if len(parts) < 3 {
				fmt.Println("usage: put <key> <value>")
				continue
			}
			if err := eng.Put([]byte(parts[1]), []byte(strings.Join(parts[2:], " "))); err != nil {
				fmt.Printf("error: %v\n", err)
			} else {
				fmt.Println("OK")
			}
		case "get":
			if len(parts) < 2 {
				fmt.Println("usage: get <key>")
				continue
			}
			val, err := eng.Get([]byte(parts[1]))
			if err != nil {
				fmt.Printf("error: %v\n", err)
			} else {
				fmt.Printf("%s\n", val)
			}
		case "delete":
			if len(parts) < 2 {
				fmt.Println("usage: delete <key>")
				continue
			}
			if err := eng.Delete([]byte(parts[1])); err != nil {
				fmt.Printf("error: %v\n", err)
			} else {
				fmt.Println("OK")
			}
		case "scan":
			if len(parts) < 3 {
				fmt.Println("usage: scan <start> <end>")
				continue
			}
			results, err := eng.Scan([]byte(parts[1]), []byte(parts[2]))
			if err != nil {
				fmt.Printf("error: %v\n", err)
			} else {
				for _, item := range results {
					fmt.Printf("%s -> %s\n", item.Key, item.Value)
				}
				fmt.Printf("(%d results)\n", len(results))
			}
		case "stats":
			eng.PrintStats(os.Stdout)
		case "compact":
			if err := eng.Compact(); err != nil {
				fmt.Printf("error: %v\n", err)
			} else {
				fmt.Println("compaction triggered")
			}
		case "quit", "exit", "q":
			return
		default:
			fmt.Printf("unknown command: %s\n", cmd)
		}
	}
}
