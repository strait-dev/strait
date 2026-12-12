package docscheck

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"unicode/utf8"
)

// dashes are the en dash and the em dash, written as escapes so that this file
// passes its own check.
const dashes = "\u2013\u2014"

// frozenFile reports whether a file keeps its dashes: release notes quote old
// commits, and an applied migration is never edited. A new migration is not
// frozen.
func frozenFile(name string) bool {
	return path.Base(name) == "CHANGELOG.md" ||
		strings.HasPrefix(name, "apps/strait/migrations/v1/") ||
		name == "apps/strait/migrations/000001_extensions_pgque.up.sql"
}

// CountDashes returns the number of en and em dashes in a text file, and 0 for a
// frozen file or one that is not text.
func CountDashes(name string, content []byte) int {
	if frozenFile(name) || !utf8.Valid(content) {
		return 0
	}
	count := 0
	for _, r := range string(content) {
		if strings.ContainsRune(dashes, r) {
			count++
		}
	}
	return count
}

// CheckDashes compares the dashes found in each file with those still allowed
// and returns one message per file that differs. A file below its number fails
// too, so the allowed numbers only go down.
func CheckDashes(found, allowed map[string]int) []string {
	names := maps.Clone(allowed)
	if names == nil {
		names = make(map[string]int, len(found))
	}
	maps.Copy(names, found)

	var problems []string
	for _, name := range slices.Sorted(maps.Keys(names)) {
		switch has, may := found[name], allowed[name]; {
		case has > may:
			problems = append(problems, fmt.Sprintf(
				"%s has %d en or em dashes, %d allowed: use a comma, a colon, parentheses or two sentences", name, has, may))
		case has < may:
			problems = append(problems, fmt.Sprintf(
				"%s has %d en or em dashes, %d allowed: lower its number in dashesLeft, or remove it at 0", name, has, may))
		}
	}
	return problems
}
