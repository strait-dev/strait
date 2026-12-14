// Package gostmtlint rejects go statements in server code, and the Go method of the
// standard library's WaitGroup, which is one. A goroutine started with either has no
// owner that reads its failure, and a panic in it ends the process. It also rejects
// the concurrency libraries that tick replaced, in every Go file.
package gostmtlint

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
)

// scannedDirs hold the server's code, relative to the Go module root.
var scannedDirs = []string{"cmd", "internal"}

// exemptDirs hold test tools. They run beside the server and never in it.
var exemptDirs = []string{"internal/crash", "internal/loadtest", "internal/testutil"}

// Problem is one finding.
type Problem struct {
	// File is slash separated and relative to the module root.
	File string
	Line int
	// Import is the retired library the line imports. Empty for a goroutine.
	Import string
}

// String formats a problem as "file:line message".
func (p Problem) String() string {
	if p.Import != "" {
		return fmt.Sprintf("%s:%d imports %s: use github.com/leonardomso/tick", p.File, p.Line, p.Import)
	}
	return fmt.Sprintf("%s:%d starts a goroutine nothing owns: use tick.Run, a tick.Scope or a pool.Pool, and telemetry.RunRecovered for each pass",
		p.File, p.Line)
}

// Check returns every goroutine that the non-test Go files under cmd and internal of
// root start by hand. It reads a file whatever its build constraints are.
func Check(root string) ([]Problem, error) {
	module := os.DirFS(root)
	packages := map[string][]source{}
	for _, dir := range scannedDirs {
		err := walkGo(module, dir, func(name string, isTest bool) error {
			if isTest || exempt(path.Dir(name)) {
				return nil
			}
			src, err := parse(module, name, parser.SkipObjectResolution)
			packages[path.Dir(name)] = append(packages[path.Dir(name)], src)
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	var problems []Problem
	for _, files := range packages {
		groups := waitGroupNames(files)
		for _, src := range files {
			problems = append(problems, src.goroutines(groups)...)
		}
	}
	sortProblems(problems)
	return problems, nil
}

// retiredImports are the libraries tick replaced. A subpackage counts too.
var retiredImports = []string{
	"github.com/sourcegraph/conc", "github.com/alitto/pond", "github.com/failsafe-go/failsafe-go",
}

// CheckImports returns every import of a library that tick replaced, in all Go files of
// root, tests and test tools included.
func CheckImports(root string) ([]Problem, error) {
	module := os.DirFS(root)
	var problems []Problem
	err := walkGo(module, ".", func(name string, _ bool) error {
		src, err := parse(module, name, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, spec := range src.file.Imports {
			imported := strings.Trim(spec.Path.Value, "\"")
			if slices.ContainsFunc(retiredImports, func(lib string) bool {
				return imported == lib || strings.HasPrefix(imported, lib+"/")
			}) {
				problems = append(problems, Problem{File: name, Line: src.line(spec), Import: imported})
			}
		}
		return nil
	})
	sortProblems(problems)
	return problems, err
}

// walkGo calls visit for every Go file under dir outside testdata.
func walkGo(module fs.FS, dir string, visit func(name string, isTest bool) error) error {
	err := fs.WalkDir(module, dir, func(name string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if path.Base(name) == "testdata" {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") {
			return nil
		}
		return visit(name, strings.HasSuffix(name, "_test.go"))
	})
	if err != nil {
		return fmt.Errorf("walk %s: %w", dir, err)
	}
	return nil
}

// exempt reports whether dir is a test tool or lies in one.
func exempt(dir string) bool {
	return slices.ContainsFunc(exemptDirs, func(tool string) bool {
		return dir == tool || strings.HasPrefix(dir, tool+"/")
	})
}

// source is one parsed file of the module.
type source struct {
	name string
	fset *token.FileSet
	file *ast.File
}

func parse(module fs.FS, name string, mode parser.Mode) (source, error) {
	content, err := fs.ReadFile(module, name)
	if err != nil {
		return source{}, fmt.Errorf("read %s: %w", name, err)
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, content, mode)
	if err != nil {
		return source{}, fmt.Errorf("parse %s: %w", name, err)
	}
	return source{name: name, fset: fset, file: file}, nil
}

func (s source) line(n ast.Node) int { return s.fset.Position(n.Pos()).Line }

// goroutines returns the go statements of the file, and its calls of Go on one of groups.
func (s source) goroutines(groups map[string]bool) []Problem {
	var found []Problem
	ast.Inspect(s.file, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			found = append(found, Problem{File: s.name, Line: s.line(n)})
		case *ast.CallExpr:
			if call, ok := n.Fun.(*ast.SelectorExpr); ok && call.Sel.Name == "Go" && groups[lastName(call.X)] {
				found = append(found, Problem{File: s.name, Line: s.line(n)})
			}
		}
		return true
	})
	return found
}

// waitGroupNames returns the variables, parameters and fields that the files of one
// package declare as a sync.WaitGroup. It goes by name and not by type, so a tick.Scope
// with the name of a WaitGroup in the same package is a finding too: rename it.
func waitGroupNames(files []source) map[string]bool {
	names := map[string]bool{}
	for _, src := range files {
		ast.Inspect(src.file, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.Field:
				addWaitGroups(names, n.Names, n.Type)
			case *ast.ValueSpec:
				addWaitGroups(names, n.Names, n.Type)
			}
			return true
		})
	}
	return names
}

func addWaitGroups(names map[string]bool, declared []*ast.Ident, typ ast.Expr) {
	if star, ok := typ.(*ast.StarExpr); ok {
		typ = star.X
	}
	sel, ok := typ.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "WaitGroup" || lastName(sel.X) != "sync" {
		return
	}
	for _, name := range declared {
		names[name.Name] = true
	}
}

// lastName returns the last name of an expression such as s.owner.group, or "".
func lastName(e ast.Expr) string {
	switch e := e.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return e.Sel.Name
	default:
		return ""
	}
}

func sortProblems(problems []Problem) {
	slices.SortFunc(problems, func(a, b Problem) int {
		return cmp.Or(strings.Compare(a.File, b.File), cmp.Compare(a.Line, b.Line))
	})
}
