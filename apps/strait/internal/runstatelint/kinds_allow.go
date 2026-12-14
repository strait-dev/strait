package runstatelint

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// KindsAllowFile lists the statements whose run kinds are not decided yet, relative to the module
// root.
const KindsAllowFile = "internal/runstatelint/kinds_allowlist.txt"

// KindsEntry allows Count statements of the function or package-level name In to leave the kind open.
type KindsEntry struct {
	File  string
	In    string
	Count int
	// Owner is the work item that decides them.
	Owner string
	Line  int
}

// entryFields is the number of words of a line of the allow-list.
const entryFields = 4

// holder is what an entry stands for: a name in a file.
type holder struct{ file, in string }

// CheckKindsTree is CheckKinds without the problems the allow-list of root covers. An entry that
// covers more statements than there are is a problem too, so the list shrinks with the code.
func CheckKindsTree(root string) ([]Problem, error) {
	allow, err := readKindsAllowList(filepath.Join(root, filepath.FromSlash(KindsAllowFile)))
	if err != nil {
		return nil, err
	}
	problems, err := CheckKinds(root)
	if err != nil {
		return nil, err
	}
	return withoutAllowed(problems, allow), nil
}

func readKindsAllowList(path string) ([]KindsEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open the allow-list of run kinds: %w", err)
	}
	defer f.Close()
	return ParseKindsAllowList(f)
}

// ParseKindsAllowList reads lines of "file name count owner". Blank lines and lines that start with
// "#" are skipped.
func ParseKindsAllowList(r io.Reader) ([]KindsEntry, error) {
	var entries []KindsEntry
	seen := map[holder]bool{}
	lines := bufio.NewScanner(r)
	for line := 1; lines.Scan(); line++ {
		text := strings.TrimSpace(lines.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Fields(text)
		if len(fields) != entryFields {
			return nil, fmt.Errorf("line %d: want \"file name count owner\", got %q", line, text)
		}
		count, err := strconv.Atoi(fields[2])
		if err != nil || count < 1 {
			return nil, fmt.Errorf("line %d: count %q must be a positive number", line, fields[2])
		}
		at := holder{fields[0], fields[1]}
		if seen[at] {
			return nil, fmt.Errorf("line %d: %s %s is listed twice", line, at.file, at.in)
		}
		seen[at] = true
		entries = append(entries, KindsEntry{File: at.file, In: at.in, Count: count, Owner: fields[3], Line: line})
	}
	if err := lines.Err(); err != nil {
		return nil, fmt.Errorf("read the allow-list of run kinds: %w", err)
	}
	return entries, nil
}

// withoutAllowed drops the open statements an entry covers. A name with more of them than its entry
// allows keeps them all: nothing says which one is new.
func withoutAllowed(problems []Problem, allow []KindsEntry) []Problem {
	open := map[holder]int{}
	for _, p := range problems {
		if p.Message == missingKinds {
			open[holder{p.File, p.In}]++
		}
	}
	covered := map[holder]bool{}
	var left []Problem
	for _, e := range allow {
		at := holder{e.File, e.In}
		switch found := open[at]; {
		case found < e.Count:
			left = append(left, Problem{File: KindsAllowFile, Line: e.Line, Message: fmt.Sprintf(
				"%s of %s has %d open statement(s) and the entry allows %d: lower or remove it", e.In, e.File, found, e.Count)})
			covered[at] = true
		case found == e.Count:
			covered[at] = true
		}
	}
	for _, p := range problems {
		if p.Message != missingKinds || !covered[holder{p.File, p.In}] {
			left = append(left, p)
		}
	}
	sortProblems(left)
	return left
}
