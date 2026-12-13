// Package docscheck checks the maintainer docs against the code: every package
// under apps/strait/internal has a README.md, a module README follows the
// template in apps/strait/docs/contributing/module-readme.md, and the Go names
// and relative links a README gives exist.
package docscheck

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// TemplateHeadings are the second-level headings every module README carries,
// in this order. Keep this list and the template in
// apps/strait/docs/contributing/module-readme.md identical.
var TemplateHeadings = []string{
	"Interface",
	"Hides",
	"Seams",
	"Edges",
	"Data",
	"How it works",
	"Invariants and gotchas",
	"Testing",
	"Changing it",
}

// Packages returns the names of the directories directly under internalDir
// that hold Go code anywhere in their tree, sorted. Directories whose names
// start with "." or "_", and testdata directories, are skipped, matching the
// go tool.
func Packages(internalDir string) ([]string, error) {
	entries, err := os.ReadDir(internalDir)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", internalDir, err)
	}
	var pkgs []string
	for _, entry := range entries {
		if !entry.IsDir() || ignoredDir(entry.Name()) {
			continue
		}
		hasGo, err := containsGo(filepath.Join(internalDir, entry.Name()))
		if err != nil {
			return nil, err
		}
		if hasGo {
			pkgs = append(pkgs, entry.Name())
		}
	}
	slices.Sort(pkgs)
	return pkgs, nil
}

// GoPackages returns every directory under internalDir, at any depth, that holds
// a Go file itself, as sorted slash-separated paths relative to internalDir. It
// skips the directories the go tool ignores.
func GoPackages(internalDir string) ([]string, error) {
	var pkgs []string
	err := walkFiles(internalDir, func(path string) error {
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		rel, err := filepath.Rel(internalDir, filepath.Dir(path))
		if err != nil {
			return fmt.Errorf("locate %s: %w", path, err)
		}
		pkgs = append(pkgs, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(pkgs)
	return slices.Compact(pkgs), nil
}

func ignoredDir(name string) bool {
	return strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata"
}

// errFoundGo stops the directory walk at the first Go file.
var errFoundGo = errors.New("found go file")

func containsGo(dir string) (bool, error) {
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if path != dir && ignoredDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(d.Name(), ".go") {
			return errFoundGo
		}
		return nil
	})
	switch {
	case err == nil:
		return false, nil
	case errors.Is(err, errFoundGo):
		return true, nil
	default:
		return false, fmt.Errorf("walk %s: %w", dir, err)
	}
}

// CheckREADME returns one message per way content breaks the template for
// package pkg: a first heading other than "# pkg", and each template heading
// that is missing or out of order. Headings inside fenced code blocks are
// ignored. An empty result means the README passes.
func CheckREADME(pkg, content string) []string {
	h1, h2s, scanErr := headings(content)

	var problems []string
	if scanErr != nil {
		// Headings after the failed line were never read, so every message
		// below would be noise; report the cause alone.
		return []string{fmt.Sprintf("cannot read the README: %v", scanErr)}
	}
	if want := "# " + pkg; h1 != want {
		if h1 == "" {
			problems = append(problems, fmt.Sprintf("first heading must be %q, found none", want))
		} else {
			problems = append(problems, fmt.Sprintf("first heading must be %q, found %q", want, h1))
		}
	}

	last := -1
	for _, heading := range TemplateHeadings {
		idx := slices.Index(h2s, heading)
		switch {
		case idx < 0:
			problems = append(problems, fmt.Sprintf("missing heading %q", "## "+heading))
		case idx < last:
			problems = append(problems, fmt.Sprintf("heading %q is out of order", "## "+heading))
		default:
			last = idx
		}
	}
	return problems
}

// maxLineBytes is the longest README line headings reads. A longer line makes
// the scan fail loudly instead of hiding the headings after it.
const maxLineBytes = 1 << 20

// headings returns the first heading line of any level, trimmed, and the text
// of every level-two heading, skipping fenced code blocks. It returns the scan
// error when a line is longer than maxLineBytes.
func headings(content string) (first string, level2 []string, err error) {
	var fence string
	scanner := bufio.NewScanner(strings.NewReader(content))
	scanner.Buffer(make([]byte, 0, 64*1024), maxLineBytes)
	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), " \t")
		trimmed := strings.TrimLeft(line, " ")
		if marker := fenceMarker(trimmed); marker != "" {
			switch {
			case fence == "":
				fence = marker
			case strings.HasPrefix(trimmed, fence) && strings.TrimLeft(trimmed, fence[:1]) == "":
				fence = ""
			}
			continue
		}
		if fence != "" || !strings.HasPrefix(line, "#") {
			continue
		}
		if first == "" {
			first = line
		}
		if text, ok := strings.CutPrefix(line, "## "); ok {
			level2 = append(level2, strings.TrimSpace(text))
		}
	}
	if err := scanner.Err(); err != nil {
		return "", nil, fmt.Errorf("scan headings: %w", err)
	}
	return first, level2, nil
}

// fenceMarker returns the run of backticks or tildes that opens or closes a
// fenced code block, or "" when line is not a fence.
func fenceMarker(line string) string {
	for _, ch := range []string{"`", "~"} {
		n := len(line) - len(strings.TrimLeft(line, ch))
		if n >= 3 {
			return line[:n]
		}
	}
	return ""
}
