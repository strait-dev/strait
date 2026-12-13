package depguardcheck

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// allowListFields counts the columns of a line: directory, import, phase, owner.
const allowListFields = 4

// AllowListFile is the allow-list, relative to the Go module root.
const AllowListFile = "internal/depguardcheck/allowlist.txt"

// Edge is one import that breaks the rules today.
type Edge struct {
	// Dir is the unit directory that imports.
	Dir string
	// Import is the full import path.
	Import string
	// Phase is the delivery phase that removes the edge.
	Phase string
	// Owner is the module whose work removes the edge.
	Owner string
	// Line is the line in the allow-list file.
	Line int
}

// Key identifies an edge regardless of its phase and owner.
func (e Edge) Key() string { return e.Dir + " " + e.Import }

var edgePhases = []string{"P3", "P4", "P5", "P6", "P7", "P8", "P9", "G"}

// ParseAllowList reads one edge per line as "dir import phase owner". Blank
// lines and lines starting with "#" are skipped. A malformed line, an unknown
// phase, or a repeated edge is an error.
func ParseAllowList(r io.Reader) ([]Edge, error) {
	var edges []Edge
	seen := map[string]int{}
	sc := bufio.NewScanner(r)
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Fields(text)
		if len(fields) != allowListFields {
			return nil, fmt.Errorf("line %d: want \"dir import phase owner\", got %q", line, text)
		}
		e := Edge{Dir: fields[0], Import: fields[1], Phase: fields[2], Owner: fields[3], Line: line}
		if !slices.Contains(edgePhases, e.Phase) {
			return nil, fmt.Errorf("line %d: unknown phase %q", line, e.Phase)
		}
		if first, dup := seen[e.Key()]; dup {
			return nil, fmt.Errorf("line %d: %s repeats line %d", line, e.Key(), first)
		}
		seen[e.Key()] = line
		edges = append(edges, e)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read allow-list: %w", err)
	}
	return edges, nil
}

// LoadAllowList parses the allow-list file at path.
func LoadAllowList(path string) ([]Edge, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open allow-list: %w", err)
	}
	defer f.Close()

	edges, err := ParseAllowList(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return edges, nil
}
