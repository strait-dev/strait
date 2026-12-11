// Package skiplocklint rejects queues built on row locks that skip locked rows.
// Ready work goes through PgQue's snapshot batches, so the clause may appear only
// where the allow-list still records it.
package skiplocklint

import (
	"bufio"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// AllowListFile is the allow-list, relative to the Go module root.
const AllowListFile = "internal/skiplocklint/allowlist.txt"

// clauseRe matches the clause in any case and across any white space. The
// source spells it with a character class so that it does not match itself.
var clauseRe = regexp.MustCompile(`(?i)\bskip\s+locked\b`)

// vendored lists the PgQue SQL, which changes through its own update step and is
// not Strait's queue code.
var vendored = []string{
	"migrations/000001_extensions_pgque.up.sql",
}

// skippedDirs are never scanned. The v1 migrations are an archive that no binary
// embeds or runs.
var skippedDirs = []string{
	"migrations/v1",
}

// Use is one occurrence of the clause.
type Use struct {
	// File is slash separated and relative to the module root.
	File string
	Line int
}

// Entry allows a number of uses in one file.
type Entry struct {
	File  string
	Count int
	// Owner is the work item or phase that removes the uses.
	Owner string
	Line  int
}

// Problem is a use the allow-list does not cover, or an entry that allows more
// than the file holds.
type Problem struct {
	File    string
	Line    int
	Message string
}

// String formats a problem as "file:line message".
func (p Problem) String() string {
	return fmt.Sprintf("%s:%d %s", p.File, p.Line, p.Message)
}

// Scan reads every SQL file and every string literal of every non-test Go file
// under root. Comments do not count, in either language.
//
//nolint:cyclop,gocognit,gocyclo // one directory walk, one case per file kind
func Scan(root string) ([]Use, error) {
	var uses []Use
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return fmt.Errorf("relative path of %s: %w", path, err)
		}
		rel = filepath.ToSlash(rel)
		name := d.Name()
		if d.IsDir() {
			if rel != "." && (strings.HasPrefix(name, ".") || name == "testdata" || name == "vendor" || name == "node_modules" || slices.Contains(skippedDirs, rel)) {
				return filepath.SkipDir
			}
			return nil
		}
		switch {
		case slices.Contains(vendored, rel):
		case strings.HasSuffix(name, ".sql"):
			content, err := os.ReadFile(path) // #nosec G122 -- the walk reads the repository tree its caller names, not an attacker-writable directory
			if err != nil {
				return fmt.Errorf("read %s: %w", rel, err)
			}
			for _, line := range matchLines(string(content)) {
				uses = append(uses, Use{File: rel, Line: line})
			}
		case strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go"):
			found, err := scanGo(fset, path)
			if err != nil {
				return fmt.Errorf("scan %s: %w", rel, err)
			}
			for _, line := range found {
				uses = append(uses, Use{File: rel, Line: line})
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", root, err)
	}
	return uses, nil
}

// matchLines returns the line of each use in a piece of SQL, counting from 1.
func matchLines(sql string) []int {
	code := stripSQLComments(sql)
	found := clauseRe.FindAllStringIndex(code, -1)
	lines := make([]int, 0, len(found))
	for _, loc := range found {
		lines = append(lines, 1+strings.Count(code[:loc[0]], "\n"))
	}
	return lines
}

// stripSQLComments blanks line and block comments and keeps every newline, so
// line numbers hold. Quoted text stays: dynamic SQL runs it.
//
//nolint:cyclop,gocognit,gocyclo // a character scanner, one case per lexical state
func stripSQLComments(sql string) string {
	out := []byte(sql)
	var quote byte
	depth := 0
	line := false
	for i := 0; i < len(out); i++ {
		c := out[i]
		var next byte
		if i+1 < len(out) {
			next = out[i+1]
		}
		switch {
		case line:
			if c == '\n' {
				line = false
				continue
			}
			out[i] = ' '
		case depth > 0:
			switch {
			case c == '*' && next == '/':
				depth--
				out[i], out[i+1] = ' ', ' '
				i++
			case c == '/' && next == '*':
				depth++
				out[i], out[i+1] = ' ', ' '
				i++
			case c != '\n':
				out[i] = ' '
			}
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '-' && next == '-':
			line = true
			out[i] = ' '
		case c == '/' && next == '*':
			depth = 1
			out[i], out[i+1] = ' ', ' '
			i++
		}
	}
	return string(out)
}

// scanGo returns the line of each use in the string literals of a Go file.
// Literals joined with "+" are read as one string.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // one walk of the syntax tree
func scanGo(fset *token.FileSet, path string) ([]int, error) {
	file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}
	var lines []int
	var visit func(ast.Node) bool
	scanJoined := func(parts []*ast.BasicLit) {
		var text strings.Builder
		for _, lit := range parts {
			value, err := strconv.Unquote(lit.Value)
			if err != nil {
				continue
			}
			text.WriteString(value)
		}
		first := fset.Position(parts[0].Pos()).Line
		raw := strings.HasPrefix(parts[0].Value, "`")
		for _, line := range matchLines(text.String()) {
			// Only a raw literal spans source lines; elsewhere the literal's
			// own line is the useful one.
			if !raw {
				line = 1
			}
			lines = append(lines, first+line-1)
		}
	}
	visit = func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.BinaryExpr:
			if node.Op != token.ADD {
				return true
			}
			var literals []*ast.BasicLit
			var others []ast.Expr
			var flatten func(ast.Expr)
			flatten = func(e ast.Expr) {
				switch x := e.(type) {
				case *ast.BinaryExpr:
					if x.Op == token.ADD {
						flatten(x.X)
						flatten(x.Y)
						return
					}
				case *ast.ParenExpr:
					flatten(x.X)
					return
				case *ast.BasicLit:
					if x.Kind == token.STRING {
						literals = append(literals, x)
						return
					}
				}
				others = append(others, e)
			}
			flatten(node)
			if len(literals) > 0 {
				scanJoined(literals)
			}
			for _, e := range others {
				ast.Inspect(e, visit)
			}
			return false
		case *ast.BasicLit:
			if node.Kind == token.STRING {
				scanJoined([]*ast.BasicLit{node})
			}
		}
		return true
	}
	ast.Inspect(file, visit)
	slices.Sort(lines)
	return lines, nil
}

// ParseAllowList reads one entry per line as "file count owner", with an
// optional reason after the owner. Blank lines and "#" lines are skipped.
func ParseAllowList(r io.Reader) ([]Entry, error) {
	var entries []Entry
	seen := map[string]bool{}
	sc := bufio.NewScanner(r)
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Fields(text)
		if len(fields) < 3 {
			return nil, fmt.Errorf("line %d: want \"file count owner\", got %q", line, text)
		}
		count, err := strconv.Atoi(fields[1])
		if err != nil || count < 1 {
			return nil, fmt.Errorf("line %d: count %q must be a positive number", line, fields[1])
		}
		if seen[fields[0]] {
			return nil, fmt.Errorf("line %d: %s is listed twice", line, fields[0])
		}
		seen[fields[0]] = true
		entries = append(entries, Entry{File: fields[0], Count: count, Owner: fields[2], Line: line})
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read allow-list: %w", err)
	}
	return entries, nil
}

// Check compares the uses with the allow-list. A file must hold exactly the
// number of uses its entry allows, so removing a use also shrinks the list.
func Check(uses []Use, allow []Entry) []Problem {
	byFile := map[string][]int{}
	for _, u := range uses {
		byFile[u.File] = append(byFile[u.File], u.Line)
	}
	allowed := map[string]Entry{}
	for _, e := range allow {
		allowed[e.File] = e
	}

	var out []Problem
	for file, lines := range byFile {
		entry := allowed[file]
		if len(lines) <= entry.Count {
			continue
		}
		for _, line := range lines {
			out = append(out, Problem{
				File: file,
				Line: line,
				Message: fmt.Sprintf("claims rows by skipping locked ones (%d in this file, %d allowed): read PgQue batches or run one leader instead",
					len(lines), entry.Count),
			})
		}
	}
	for _, e := range allow {
		if found := len(byFile[e.File]); found < e.Count {
			out = append(out, Problem{
				File:    AllowListFile,
				Line:    e.Line,
				Message: fmt.Sprintf("%s holds %d use(s) but the entry allows %d; lower or remove it", e.File, found, e.Count),
			})
		}
	}
	slices.SortFunc(out, func(a, b Problem) int {
		if c := strings.Compare(a.File, b.File); c != 0 {
			return c
		}
		return a.Line - b.Line
	})
	return out
}

// CheckTree scans root and checks it against the allow-list file under it.
func CheckTree(root string) ([]Problem, error) {
	f, err := os.Open(filepath.Join(root, filepath.FromSlash(AllowListFile)))
	if err != nil {
		return nil, fmt.Errorf("open allow-list: %w", err)
	}
	defer f.Close()

	allow, err := ParseAllowList(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", AllowListFile, err)
	}
	uses, err := Scan(root)
	if err != nil {
		return nil, err
	}
	return Check(uses, allow), nil
}
