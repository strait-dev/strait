package main

import (
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
)

// Target is one fuzz test.
type Target struct {
	Package string `json:"package"`
	Name    string `json:"name"`
	// Tags is the build tag the target needs, or "-" for none: the workflow
	// reads the fields as words.
	Tags string `json:"tags"`
}

// FuzzShard is the targets of one fuzz job.
type FuzzShard struct {
	Name    string   `json:"name"`
	Targets []Target `json:"targets"`
}

// targetsPerShard keeps a fuzz job near ten minutes: it fuzzes two targets at a
// time for 30 s each.
const targetsPerShard = 36

// fuzzTargets finds every fuzz test of the module.
func fuzzTargets(dir string) ([]Target, error) {
	var targets []Target
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path != dir && (name == "testdata" || strings.HasPrefix(name, ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, "_test.go") {
			return nil
		}
		found, err := fileTargets(dir, path)
		targets = append(targets, found...)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("find fuzz tests: %w", err)
	}
	return targets, nil
}

func fileTargets(dir, path string) ([]Target, error) {
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	var names []string
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && isFuzzTest(fn) {
			names = append(names, fn.Name.Name)
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	tags, err := tagsOf(file)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	rel, err := filepath.Rel(dir, filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("package of %s: %w", path, err)
	}
	targets := make([]Target, len(names))
	for i, name := range names {
		targets[i] = Target{Package: "./" + filepath.ToSlash(rel), Name: name, Tags: tags}
	}
	return targets, nil
}

func isFuzzTest(fn *ast.FuncDecl) bool {
	if fn.Recv != nil || !strings.HasPrefix(fn.Name.Name, "Fuzz") || len(fn.Type.Params.List) != 1 {
		return false
	}
	star, ok := fn.Type.Params.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "F"
}

// tagsOf is the build tag a file needs on a Linux runner.
func tagsOf(file *ast.File) (string, error) {
	for _, group := range file.Comments {
		if group.Pos() > file.Package {
			break
		}
		for _, comment := range group.List {
			if !constraint.IsGoBuild(comment.Text) {
				continue
			}
			expr, err := constraint.Parse(comment.Text)
			if err != nil {
				return "", fmt.Errorf("build constraint: %w", err)
			}
			for _, tags := range []string{"-", "integration"} {
				if expr.Eval(func(tag string) bool { return tag == tags || tag == "linux" || tag == "unix" }) {
					return tags, nil
				}
			}
			// Failing beats skipping a target without a word.
			return "", fmt.Errorf("no fuzz job builds %q", comment.Text)
		}
	}
	return "-", nil
}

func fuzzShards(targets []Target) []FuzzShard {
	shards := []FuzzShard{}
	if len(targets) == 0 {
		return shards
	}
	count := (len(targets) + targetsPerShard - 1) / targetsPerShard
	for i := range count {
		shards = append(shards, FuzzShard{Name: fmt.Sprintf("fuzz-%d", i+1)})
	}
	// Dealing them out spreads the packages, so that no job compiles all of the
	// largest one.
	slices.SortStableFunc(targets, func(a, b Target) int { return strings.Compare(a.Package, b.Package) })
	for i, target := range targets {
		shards[i%count].Targets = append(shards[i%count].Targets, target)
	}
	return shards
}
