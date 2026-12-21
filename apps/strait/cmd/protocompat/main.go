// Command protocompat writes what is derived from the protocol release list and the protocol
// constants: the generated parts of the protocol reference pages, and the binary form of the message
// fixtures. With -check it writes nothing and exits 1 when something is out of date.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"strait/internal/workers/protocol"
)

var errStale = errors.New("out of date, run: make proto-release")

func main() {
	check := flag.Bool("check", false, "write nothing, and exit 1 when a file is out of date")
	docs := flag.String("docs", "../docs/reference", "directory of the protocol reference pages")
	fixtures := flag.String("fixtures", "testdata/protocol", "directory of the fixtures, one directory for each protocol version")
	results := flag.String("results", "internal/workers/protocol/conformance", "directory of the committed conformance results of the SDKs")
	flag.Parse()
	if err := run(os.Stdout, protocol.Current(), paths{docs: *docs, fixtures: *fixtures, results: *results}, *check); err != nil {
		fmt.Fprintln(os.Stderr, "protocompat:", err)
		os.Exit(1)
	}
}

// paths are the directories protocompat reads and writes.
type paths struct {
	docs, fixtures, results string
}

func run(stdout io.Writer, list protocol.ReleaseList, dirs paths, check bool) error {
	// A row of the SDK table is a claim that the pair was tested: it needs a passing result of the
	// conformance suite, in either mode.
	if err := protocol.CheckSDKResults(list, os.DirFS(dirs.results)); err != nil {
		return fmt.Errorf("%s: %w", dirs.results, err)
	}
	docs, fixtures := dirs.docs, dirs.fixtures
	files := map[string][]byte{}
	for _, page := range pages(list) {
		path := filepath.Join(docs, page.file)
		committed, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read page: %w", err)
		}
		updated, err := page.update(string(committed))
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if updated != string(committed) {
			files[path] = []byte(updated)
		}
	}
	if err := addMissingFixtures(files, filepath.Join(fixtures, list.Protocol.Supported()[0].String())); err != nil {
		return err
	}

	var stale error
	for path, content := range files {
		if check {
			stale = errors.Join(stale, fmt.Errorf("%s: %w", path, errStale))
			continue
		}
		if err := os.WriteFile(path, content, 0o644); err != nil { // #nosec G306 -- committed files, readable by everyone
			return fmt.Errorf("write: %w", err)
		}
		fmt.Fprintln(stdout, "wrote", path)
	}
	return stale
}
