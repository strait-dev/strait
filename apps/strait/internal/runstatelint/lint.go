// Package runstatelint rejects a query that finds runs by state without index_state, and a statement
// on runs that does not say which run kinds it covers. The state indexes of runs name index_state, so
// a query that names state alone reads the whole table.
package runstatelint

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// scannedDirs hold the server's code, relative to the Go module root.
var scannedDirs = []string{"cmd", "internal"}

// exemptDirs hold test tools. They run beside the server and never in it.
var exemptDirs = []string{"internal/crash", "internal/loadtest", "internal/testutil"}

// exemptionMark starts the comment that exempts the statement under it. The reason follows.
const exemptionMark = "state-ok:"

// Problem is one query, or one exemption that exempts nothing.
type Problem struct {
	// File is slash separated and relative to the module root.
	File    string
	Line    int
	Message string
	// In is the function or package-level name that holds a statement whose kinds are open.
	In string
}

// String formats a problem as "file:line message".
func (p Problem) String() string { return fmt.Sprintf("%s:%d %s", p.File, p.Line, p.Message) }

const (
	missingIndexState = "finds runs by state without index_state, so no state index serves it: " +
		"filter on both columns, or write // " + exemptionMark + " <reason> above the statement"
	missingReason = "the exemption gives no reason: write // " + exemptionMark + " <reason>"
	unusedMark    = "the exemption is above no statement that needs it: remove it"
)

// Check returns the problems of the non-test Go files under cmd and internal of root, by file and
// line. It reads a file whatever its build constraints are.
func Check(root string) ([]Problem, error) {
	sources, err := parseTree(root)
	if err != nil {
		return nil, err
	}
	texts := packageTexts(sources)
	var problems []Problem
	for _, src := range sources {
		problems = append(problems, src.problems(texts)...)
	}
	sortProblems(problems)
	return problems, nil
}

func sortProblems(problems []Problem) {
	slices.SortFunc(problems, func(a, b Problem) int {
		return cmp.Or(cmp.Compare(a.File, b.File), cmp.Compare(a.Line, b.Line))
	})
}

type source struct {
	name string
	fset *token.FileSet
	file *ast.File
}

func parseTree(root string) ([]source, error) {
	module := os.DirFS(root)
	var sources []source
	for _, dir := range scannedDirs {
		err := fs.WalkDir(module, dir, func(name string, d fs.DirEntry, walkErr error) error {
			switch {
			case walkErr != nil:
				return walkErr
			case d.IsDir():
				return enterDir(name)
			case !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go"):
				return nil
			}
			src, err := parseSource(module, name)
			sources = append(sources, src)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("walk %s: %w", dir, err)
		}
	}
	return sources, nil
}

// enterDir tells the walk to skip a directory that is not checked.
func enterDir(name string) error {
	if path.Base(name) == "testdata" || slices.Contains(exemptDirs, name) {
		return fs.SkipDir
	}
	return nil
}

func parseSource(module fs.FS, name string) (source, error) {
	content, err := fs.ReadFile(module, name)
	if err != nil {
		return source{}, fmt.Errorf("read %s: %w", name, err)
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, content, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return source{}, fmt.Errorf("parse %s: %w", name, err)
	}
	return source{name: name, fset: fset, file: file}, nil
}

// packageTexts returns the initial value of every package-level name, by directory and by package
// name, so that a statement built from named parts is read whole.
func packageTexts(sources []source) map[string]ast.Expr {
	texts := map[string]ast.Expr{}
	for _, src := range sources {
		for _, value := range src.packageValues() {
			for i, name := range value.Names {
				texts[path.Dir(src.name)+"."+name.Name] = value.Values[i]
				texts[src.file.Name.Name+"."+name.Name] = value.Values[i]
			}
		}
	}
	return texts
}

// packageValues returns the package-level declarations that give each of their names a value.
func (src source) packageValues() []*ast.ValueSpec {
	var values []*ast.ValueSpec
	for _, decl := range src.file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range gen.Specs {
			if value, ok := spec.(*ast.ValueSpec); ok && len(value.Names) == len(value.Values) {
				values = append(values, value)
			}
		}
	}
	return values
}

// statement is one string expression of a file. nodes are the expression and the nodes around it.
type statement struct {
	sql   string
	pos   token.Pos
	nodes []ast.Node
}

// statements returns every string expression of the file once, at its outermost concatenation.
// needsMark reports the texts that the caller makes a finding.
func (src source) statements(texts map[string]ast.Expr, needsMark func(sql string) bool) []statement {
	var all []statement
	names := scope{pkg: texts, needsMark: needsMark}
	ast.PreorderStack(src.file, nil, func(n ast.Node, parents []ast.Node) bool {
		if len(parents) == 1 {
			names.local = localTexts(n)
		}
		if expr, ok := n.(ast.Expr); ok && isText(expr) && !partOfText(parents) {
			all = append(all, statement{sql: src.render(expr, names, 0), pos: expr.Pos(), nodes: append(slices.Clone(parents), n)})
		}
		return true
	})
	return all
}

// scope holds the values of the names a statement may be built from.
type scope struct {
	// pkg is what packageTexts returns.
	pkg map[string]ast.Expr
	// local holds the names declared in the function around the statement, with nil for a name that
	// has no single value: a parameter, or a variable that is set more than once.
	local map[string]ast.Expr
	// needsMark is true for a text that is a finding on its own. Where a local name holds one, it is
	// reported, or exempted, there and not again in each statement that uses the name.
	needsMark func(sql string) bool
}

// localTexts returns the names that a top-level declaration declares inside itself.
//
//nolint:cyclop,gocognit,gocyclo // One case for each syntax that names a value.
func localTexts(decl ast.Node) map[string]ast.Expr {
	function, ok := decl.(*ast.FuncDecl)
	if !ok {
		return nil
	}
	local := map[string]ast.Expr{}
	set := func(name string, value ast.Expr) {
		if _, again := local[name]; again {
			value = nil
		}
		local[name] = value
	}
	ast.Inspect(function, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.Field:
			for _, name := range n.Names {
				set(name.Name, nil)
			}
		case *ast.ValueSpec:
			for i, name := range n.Names {
				if len(n.Values) == len(n.Names) {
					set(name.Name, n.Values[i])
				} else {
					set(name.Name, nil)
				}
			}
		case *ast.AssignStmt:
			for i, target := range n.Lhs {
				name, ok := target.(*ast.Ident)
				switch {
				case !ok:
				case n.Tok == token.DEFINE && len(n.Lhs) == len(n.Rhs):
					set(name.Name, n.Rhs[i])
				default:
					set(name.Name, nil)
				}
			}
		case *ast.RangeStmt:
			for _, target := range []ast.Expr{n.Key, n.Value} {
				if name, ok := target.(*ast.Ident); ok {
					set(name.Name, nil)
				}
			}
		}
		return true
	})
	return local
}

// problems checks every string expression of the file once, at its outermost concatenation.
func (src source) problems(texts map[string]ast.Expr) []Problem {
	line := func(pos token.Pos) int { return src.fset.Position(pos).Line }
	marks := src.exemptions(exemptionMark)
	var problems []Problem
	for _, text := range src.statements(texts, findsRunsByStateAlone) {
		if findsRunsByStateAlone(text.sql) && !marks.cover(text.nodes, line) {
			problems = append(problems, Problem{File: src.name, Line: line(text.pos), Message: missingIndexState})
		}
	}
	for _, mark := range marks {
		switch {
		case mark.reason == "":
			problems = append(problems, Problem{File: src.name, Line: mark.line, Message: missingReason})
		case !mark.used:
			problems = append(problems, Problem{File: src.name, Line: mark.line, Message: unusedMark})
		}
	}
	return problems
}

// exemption is one comment group that starts with the mark. line is its last line.
type exemption struct {
	line   int
	reason string
	used   bool
}

type exemptions []*exemption

// exemptions returns the comments of the file that hold mark.
func (src source) exemptions(mark string) exemptions {
	var marks exemptions
	for _, group := range src.file.Comments {
		_, reason, found := strings.Cut(group.Text(), mark)
		if found {
			marks = append(marks, &exemption{line: src.fset.Position(group.End()).Line, reason: strings.TrimSpace(reason)})
		}
	}
	return marks
}

// cover reports whether a comment stands directly above the last of nodes, or above a statement,
// declaration or field among them, which hold it.
func (marks exemptions) cover(nodes []ast.Node, line func(token.Pos) int) bool {
	covered := false
	for i, node := range nodes {
		switch node.(type) {
		case *ast.BlockStmt, *ast.File:
			continue
		case ast.Stmt, *ast.GenDecl, *ast.ValueSpec, *ast.KeyValueExpr:
		default:
			if i < len(nodes)-1 {
				continue
			}
		}
		for _, mark := range marks {
			if mark.line+1 == line(node.Pos()) {
				mark.used, covered = true, true
			}
		}
	}
	return covered
}

// isText reports whether an expression is a string literal, a concatenation with one, or a
// fmt.Sprintf of one.
func isText(expr ast.Expr) bool {
	switch e := expr.(type) {
	case *ast.BasicLit:
		return e.Kind == token.STRING
	case *ast.BinaryExpr:
		return e.Op == token.ADD && (isText(e.X) || isText(e.Y))
	case *ast.ParenExpr:
		return isText(e.X)
	case *ast.CallExpr:
		return isFormat(e) && isText(e.Args[0])
	}
	return false
}

func isFormat(call *ast.CallExpr) bool {
	function, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || function.Sel.Name != "Sprintf" || len(call.Args) == 0 {
		return false
	}
	pkg, ok := function.X.(*ast.Ident)
	return ok && pkg.Name == "fmt"
}

// partOfText reports whether the parent of a node is a text too, which is then read whole.
func partOfText(parents []ast.Node) bool {
	parent, ok := parents[len(parents)-1].(ast.Expr)
	return ok && isText(parent)
}

// unknownPart stands in a statement for a part that only a run of the program knows.
const unknownPart = " $0 "

// maxNameDepth bounds how many names in a row are followed, so a cycle ends.
const maxNameDepth = 5

// render joins the parts of a string expression and follows the names in it.
//
//nolint:cyclop,gocognit,gocyclo // One case for each kind of expression.
func (src source) render(expr ast.Expr, names scope, depth int) string {
	follow := func(value ast.Expr) string {
		if value != nil && depth < maxNameDepth {
			return src.render(value, names, depth+1)
		}
		return unknownPart
	}
	switch e := expr.(type) {
	case *ast.BasicLit:
		if text, err := strconv.Unquote(e.Value); err == nil && e.Kind == token.STRING {
			return text
		}
	case *ast.BinaryExpr:
		if e.Op == token.ADD {
			return src.render(e.X, names, depth) + src.render(e.Y, names, depth)
		}
	case *ast.ParenExpr:
		return src.render(e.X, names, depth)
	case *ast.CallExpr:
		if isFormat(e) {
			return src.renderFormat(e, names, depth)
		}
	case *ast.Ident:
		if value, ok := names.local[e.Name]; ok {
			if text := follow(value); !names.needsMark(text) {
				return text
			}
			return unknownPart
		}
		return follow(names.pkg[path.Dir(src.name)+"."+e.Name])
	case *ast.SelectorExpr:
		if pkg, ok := e.X.(*ast.Ident); ok {
			return follow(names.pkg[pkg.Name+"."+e.Sel.Name])
		}
	}
	return unknownPart
}

// formatVerb matches one verb of a format, with the number of its argument when it names one.
var formatVerb = regexp.MustCompile(`%[-+# 0]*[\d.]*(?:\[(\d+)\])?([a-zA-Z%])`)

// renderFormat puts the arguments of a fmt.Sprintf in the place of their verbs.
func (src source) renderFormat(call *ast.CallExpr, names scope, depth int) string {
	format, args := src.render(call.Args[0], names, depth), call.Args[1:]
	next := 0
	return formatVerb.ReplaceAllStringFunc(format, func(verb string) string {
		parts := formatVerb.FindStringSubmatch(verb)
		if parts[2] == "%" {
			return "%"
		}
		if number, err := strconv.Atoi(parts[1]); err == nil {
			next = number - 1
		}
		at := next
		next++
		if at < 0 || at >= len(args) {
			return unknownPart
		}
		return src.render(args[at], names, depth)
	})
}
