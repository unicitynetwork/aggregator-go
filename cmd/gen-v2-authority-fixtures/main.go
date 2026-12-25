// Command gen-v2-authority-fixtures writes the trust base v2 form of the authorities of the proof corpora
// (testdata/authorities/v2). Run it after regenerating a corpus:
//
//	go run ./cmd/gen-v2-authority-fixtures
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/unicitynetwork/aggregator-go/internal/authorityfixture"
)

func main() {
	testdata := flag.String("testdata", "testdata", "directory of the corpora; its "+authorityfixture.Dir+" is replaced")
	flag.Parse()
	if err := run(*testdata); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(testdata string) error {
	files, err := authorityfixture.Generate(testdata)
	if err != nil {
		return err
	}
	out := filepath.Join(testdata, filepath.FromSlash(authorityfixture.Dir))
	if err := os.RemoveAll(out); err != nil {
		return err
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	for name, b := range files {
		if err := os.WriteFile(filepath.Join(out, name), b, 0o644); err != nil {
			return err
		}
	}
	fmt.Printf("wrote %d files to %s\n", len(files), out)
	return nil
}
