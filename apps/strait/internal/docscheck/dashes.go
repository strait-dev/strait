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

// CheckDashes returns one problem per file that has a dash, by name.
func CheckDashes(found map[string]int) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(found)) {
		if n := found[name]; n > 0 {
			problems = append(problems, fmt.Sprintf(
				"%s has %d en or em dashes: use a comma, a colon, parentheses or two sentences", name, n))
		}
	}
	return problems
}
