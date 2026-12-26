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
	"path"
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
//nolint:cyclop,gocognit,gocyclo,maintidx // one directory walk, one case per file kind
func Scan(root string) ([]Use, error) {
	var uses []Use
	var files []goFile
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(file string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, file)
		if err != nil {
			return fmt.Errorf("relative path of %s: %w", file, err)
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
			content, err := os.ReadFile(file) // #nosec G122 -- the walk reads the repository tree its caller names, not an attacker-writable directory
			if err != nil {
				return fmt.Errorf("read %s: %w", rel, err)
			}
			for _, line := range matchLines(string(content)) {
				uses = append(uses, Use{File: rel, Line: line})
			}
		case strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go"):
			parsed, err := parser.ParseFile(fset, file, nil, parser.SkipObjectResolution)
			if err != nil {
				return fmt.Errorf("parse %s: %w", rel, err)
			}
			files = append(files, goFile{rel: rel, file: parsed})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", root, err)
	}
	values := constants(files)
	for _, f := range files {
		for _, line := range (goScanner{goFile: f, fset: fset, values: values}).uses() {
			uses = append(uses, Use{File: f.rel, Line: line})
		}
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

// goFile is one parsed file. dir and the name of its package find the names it uses.
type goFile struct {
	rel  string
	file *ast.File
}

func (f goFile) dir() string { return path.Dir(f.rel) }

// constants returns the value of every constant and package-level variable of the files, by
// directory and by package name. A constant of a function counts for its whole package, and a name
// with two values has none.
func constants(files []goFile) map[string]ast.Expr {
	values := map[string]ast.Expr{}
	set := func(key string, value ast.Expr) {
		if _, again := values[key]; again {
			value = nil
		}
		values[key] = value
	}
	for _, f := range files {
		ast.Inspect(f.file, func(n ast.Node) bool {
			if spec, ok := n.(*ast.ValueSpec); ok && len(spec.Names) == len(spec.Values) {
				for i, name := range spec.Names {
					set(f.dir()+"."+name.Name, spec.Values[i])
					set(f.file.Name.Name+":"+name.Name, spec.Values[i])
				}
			}
			return true
		})
	}
	return values
}

// part is one piece of a string that an expression builds.
type part struct {
	text string
	// line is where the text starts. Only a raw literal spans source lines.
	line int
	raw  bool
	// named is set for the value of a name, which is also read where it is declared.
	named bool
}

// goScanner finds the uses in one Go file.
type goScanner struct {
	goFile

	fset   *token.FileSet
	values map[string]ast.Expr
}

// uses returns the line of each use in the strings of the file. Parts joined with "+" or by a
// format are read as one string, with the value of a constant in the place of its name.
func (s goScanner) uses() []int {
	var lines []int
	var visit func(ast.Node) bool
	visit = func(n ast.Node) bool {
		expr, ok := n.(ast.Expr)
		if !ok || !builds(expr) {
			return true
		}
		parts, others := s.render(expr, 0)
		lines = append(lines, usesIn(parts)...)
		for _, other := range others {
			ast.Inspect(other, visit)
		}
		return false
	}
	ast.Inspect(s.file, visit)
	slices.Sort(lines)
	return lines
}

// builds reports whether an expression makes a string that render reads.
func builds(expr ast.Expr) bool {
	switch e := expr.(type) {
	case *ast.BasicLit:
		return e.Kind == token.STRING
	case *ast.BinaryExpr:
		return e.Op == token.ADD
	case *ast.CallExpr:
		return isFormat(e)
	}
	return false
}

func isFormat(call *ast.CallExpr) bool {
	function, ok := call.Fun.(*ast.SelectorExpr)
	return ok && function.Sel.Name == "Sprintf" && len(call.Args) > 0
}

// maxNameDepth bounds how many names in a row are followed, so a cycle ends.
const maxNameDepth = 5

// render returns the parts an expression joins, and the expressions in it that it cannot read.
func (s goScanner) render(expr ast.Expr, depth int) (parts []part, others []ast.Expr) {
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return s.render(e.X, depth)
	case *ast.BasicLit:
		if text, err := strconv.Unquote(e.Value); err == nil && e.Kind == token.STRING {
			return []part{{text: text, line: s.fset.Position(e.Pos()).Line, raw: strings.HasPrefix(e.Value, "`")}}, nil
		}
	case *ast.BinaryExpr:
		if e.Op == token.ADD {
			left, unread := s.render(e.X, depth)
			right, more := s.render(e.Y, depth)
			return slices.Concat(left, right), slices.Concat(unread, more)
		}
	case *ast.CallExpr:
		if isFormat(e) {
			return s.renderFormat(e, depth)
		}
	case *ast.Ident:
		return s.renderName(e, s.dir()+"."+e.Name, depth), nil
	case *ast.SelectorExpr:
		if pkg, ok := e.X.(*ast.Ident); ok {
			return s.renderName(e, pkg.Name+":"+e.Sel.Name, depth), nil
		}
	}
	return nil, []ast.Expr{expr}
}

// renderName returns the value of a name as one part, at the line that uses it.
func (s goScanner) renderName(use ast.Expr, key string, depth int) []part {
	value := s.values[key]
	if value == nil || depth >= maxNameDepth {
		return nil
	}
	parts, _ := s.render(value, depth+1)
	return []part{{text: joined(parts), line: s.fset.Position(use.Pos()).Line, named: true}}
}

// formatVerb matches one verb of a format, with the number of its argument when it names one.
var formatVerb = regexp.MustCompile(`%[-+# 0]*[\d.]*(?:\[(\d+)\])?[a-zA-Z%]`)

// renderFormat puts the arguments of a Sprintf in the place of their verbs.
//
//nolint:gocognit // One walk over the verbs of a format.
func (s goScanner) renderFormat(call *ast.CallExpr, depth int) (parts []part, others []ast.Expr) {
	format, others := s.render(call.Args[0], depth)
	args := make([][]part, len(call.Args)-1)
	for i, arg := range call.Args[1:] {
		read, unread := s.render(arg, depth)
		args[i], others = read, append(others, unread...)
	}
	next := 0
	used := make([]bool, len(args))
	for _, piece := range format {
		from := 0
		cut := func(to int) {
			before := piece
			before.text = piece.text[from:to]
			if piece.raw {
				before.line += strings.Count(piece.text[:from], "\n")
			}
			parts = append(parts, before)
		}
		for _, verb := range formatVerb.FindAllStringSubmatchIndex(piece.text, -1) {
			cut(verb[0])
			from = verb[1]
			if piece.text[verb[1]-1] == '%' {
				continue
			}
			if verb[2] >= 0 {
				if number, err := strconv.Atoi(piece.text[verb[2]:verb[3]]); err == nil {
					next = number - 1
				}
			}
			if next >= 0 && next < len(args) {
				parts = append(parts, args[next]...)
				used[next] = true
			}
			next++
		}
		cut(len(piece.text))
	}
	for i, arg := range args {
		if !used[i] {
			parts = append(append(parts, part{text: "\n"}), arg...)
		}
	}
	return parts, others
}

func joined(parts []part) string {
	var text strings.Builder
	for _, p := range parts {
		text.WriteString(p.text)
	}
	return text.String()
}

// usesIn returns the line of each use in the text that parts make. A use inside the value of one
// name is left to the place that declares it.
func usesIn(parts []part) []int {
	code := stripSQLComments(joined(parts))
	var lines []int
	for _, use := range clauseRe.FindAllStringIndex(code, -1) {
		at, start := 0, 0
		for use[0] >= start+len(parts[at].text) {
			start += len(parts[at].text)
			at++
		}
		p := parts[at]
		if p.named && use[1] <= start+len(p.text) {
			continue
		}
		if p.raw {
			p.line += strings.Count(p.text[:use[0]-start], "\n")
		}
		lines = append(lines, p.line)
	}
	return lines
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
