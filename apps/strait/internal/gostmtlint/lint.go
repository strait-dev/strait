// Package gostmtlint rejects go statements in server code. A goroutine started
// with one has no owner that waits for it, and a panic in it ends the process.
package gostmtlint

import (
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

// Problem is one go statement.
type Problem struct {
	// File is slash separated and relative to the module root.
	File string
	Line int
}

// String formats a problem as "file:line message".
func (p Problem) String() string {
	return fmt.Sprintf("%s:%d starts a goroutine nothing owns: use conc.WaitGroup or a pond pool, and telemetry.RunRecovered for each pass",
		p.File, p.Line)
}

// Check returns every go statement of the non-test Go files under cmd and
// internal of root. It reads a file whatever its build constraints are.
func Check(root string) ([]Problem, error) {
	module := os.DirFS(root)
	var problems []Problem
	for _, dir := range scannedDirs {
		err := fs.WalkDir(module, dir, func(name string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() && exempt(name) {
				return fs.SkipDir
			}
			if d.IsDir() || !serverFile(name) {
				return nil
			}
			found, err := goStatements(module, name)
			problems = append(problems, found...)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("walk %s: %w", dir, err)
		}
	}
	return problems, nil
}

// exempt reports whether no file under a directory is read.
func exempt(dir string) bool {
	return path.Base(dir) == "testdata" || slices.Contains(exemptDirs, dir)
}

func serverFile(name string) bool {
	return strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go")
}

// goStatements returns the go statements of one file of the module.
func goStatements(module fs.FS, name string) ([]Problem, error) {
	source, err := fs.ReadFile(module, name)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, source, parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", name, err)
	}
	var found []Problem
	ast.Inspect(file, func(n ast.Node) bool {
		if stmt, ok := n.(*ast.GoStmt); ok {
			found = append(found, Problem{File: name, Line: fset.Position(stmt.Pos()).Line})
		}
		return true
	})
	return found, nil
}
