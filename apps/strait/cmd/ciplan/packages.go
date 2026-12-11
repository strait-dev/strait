package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

// moduleRoot is the Go module from the repository root.
const moduleRoot = "apps/strait"

// allTags builds every file that a test suite of the repository builds.
const allTags = "integration,crash,loadtest,longtest"

// goPackage is one package as go list reports it, with its directory relative to
// the module.
type goPackage struct {
	ImportPath   string   `json:"ImportPath"`   //nolint:tagliatelle // go list names the field
	Dir          string   `json:"Dir"`          //nolint:tagliatelle // go list names the field
	Imports      []string `json:"Imports"`      //nolint:tagliatelle // go list names the field
	TestImports  []string `json:"TestImports"`  //nolint:tagliatelle // go list names the field
	XTestImports []string `json:"XTestImports"` //nolint:tagliatelle // go list names the field
	TestGoFiles  []string `json:"TestGoFiles"`  //nolint:tagliatelle // go list names the field
	XTestGoFiles []string `json:"XTestGoFiles"` //nolint:tagliatelle // go list names the field
}

func (p goPackage) testFiles() []string { return slices.Concat(p.TestGoFiles, p.XTestGoFiles) }

// graph is the module as the default build and as the all tags build see it.
type graph struct {
	plain, tagged []goPackage
}

func goList(ctx context.Context, dir, tags string) ([]goPackage, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("module directory: %w", err)
	}
	abs, err = filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, fmt.Errorf("module directory: %w", err)
	}
	cmd := exec.CommandContext(ctx, "go", "list", "-e", "-tags="+tags, //nolint:gosec // the tags are constants of this command
		"-json=ImportPath,Dir,Imports,TestImports,XTestImports,TestGoFiles,XTestGoFiles", "./...")
	cmd.Dir = abs
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list: %w: %s", err, stderr.String())
	}
	var packages []goPackage
	decoder := json.NewDecoder(bytes.NewReader(out))
	for {
		var p goPackage
		if err := decoder.Decode(&p); errors.Is(err, io.EOF) {
			return packages, nil
		} else if err != nil {
			return nil, fmt.Errorf("decode go list: %w", err)
		}
		rel, err := filepath.Rel(abs, p.Dir)
		if err != nil {
			return nil, fmt.Errorf("package directory: %w", err)
		}
		p.Dir = filepath.ToSlash(rel)
		packages = append(packages, p)
	}
}

func loadGraph(ctx context.Context, dir string) (graph, error) {
	plain, err := goList(ctx, dir, "")
	if err != nil {
		return graph{}, err
	}
	tagged, err := goList(ctx, dir, allTags)
	if err != nil {
		return graph{}, err
	}
	return graph{plain: plain, tagged: tagged}, nil
}

// tested is the packages that have tests in the default build.
func (g graph) tested() []string {
	var names []string
	for _, p := range g.plain {
		if len(p.testFiles()) > 0 {
			names = append(names, p.ImportPath)
		}
	}
	slices.Sort(names)
	return names
}

// integrationPackages is the packages with a test file that only the
// integration build holds.
func integrationPackages(plain, integration []goPackage) []string {
	inPlain := make(map[string]bool)
	for _, p := range plain {
		for _, f := range p.testFiles() {
			inPlain[p.ImportPath+"/"+f] = true
		}
	}
	var names []string
	for _, p := range integration {
		if slices.ContainsFunc(p.testFiles(), func(f string) bool { return !inPlain[p.ImportPath+"/"+f] }) {
			names = append(names, p.ImportPath)
		}
	}
	slices.Sort(names)
	return names
}

// readers are the packages whose tests read files outside the module, by what
// they read.
var readers = []struct {
	match    func(string) bool
	packages []string
}{
	{isComposeInput, []string{"strait/cmd/strait", "strait/internal/config", "strait/internal/events"}},
	{func(p string) bool { return oneOf(p, ".env.example") }, []string{"strait/internal/config", "strait/cmd/strait"}},
	{under("apps/docs/"), []string{"strait/internal/api", "strait/internal/webhook"}},
	{under(".github/"), []string{"strait/cmd/ciplan", "strait/cmd/testtimings", "strait/internal/docscheck"}},
	{func(p string) bool { return strings.HasSuffix(p, ".md") }, []string{"strait/internal/docscheck"}},
	{
		func(p string) bool { return oneOf(p, moduleRoot+"/.golangci.yml") },
		[]string{"strait/internal/depguardcheck", "strait/internal/httputil"},
	},
}

// affected is the packages with unit tests that a change can break: those the
// changed files belong to, everything that imports them, everything whose tests
// import any of those, and the packages whose tests read the changed files.
func (g graph) affected(changed []string) []string {
	byDir := make(map[string]string)
	for _, p := range slices.Concat(g.tagged, g.plain) {
		byDir[p.Dir] = p.ImportPath
	}

	hit := make(map[string]bool)
	extra := make(map[string]bool)
	for _, file := range changed {
		for _, r := range readers {
			if r.match(file) {
				for _, name := range r.packages {
					extra[name] = true
				}
			}
		}
		rel, inModule := strings.CutPrefix(file, moduleRoot+"/")
		if !inModule || strings.HasSuffix(rel, ".md") {
			continue
		}
		if rel == "go.mod" || rel == "go.sum" {
			return g.tested()
		}
		// Embedded files and test data belong to the nearest package above them.
		dir := path.Dir(rel)
		for dir != "." && byDir[dir] == "" {
			dir = path.Dir(dir)
		}
		switch name := byDir[dir]; {
		case name != "":
			hit[name] = true
		case strings.HasSuffix(rel, ".go"):
			// A Go file of no known package, such as the last file of a deleted one.
			return g.tested()
		}
	}

	all := slices.Concat(g.plain, g.tagged)
	for grew := true; grew; {
		grew = false
		for _, p := range all {
			if !hit[p.ImportPath] && slices.ContainsFunc(p.Imports, func(i string) bool { return hit[i] }) {
				hit[p.ImportPath], grew = true, true
			}
		}
	}
	// A test import breaks that package's tests, not the packages that import it.
	direct := maps.Clone(hit)
	for _, p := range all {
		imports := slices.Concat(p.TestImports, p.XTestImports)
		if slices.ContainsFunc(imports, func(i string) bool { return direct[i] }) {
			hit[p.ImportPath] = true
		}
	}
	maps.Copy(hit, extra)

	return slices.DeleteFunc(g.tested(), func(name string) bool { return !hit[name] })
}

// Group is one job of a matrix over package sets. Packages is a space separated
// list, which a workflow passes through an environment variable.
type Group struct {
	Name     string `json:"name"`
	Packages string `json:"packages"`
}

// groups splits the module for the matrix jobs. A package under none of these
// roots is in the last group, rest, so a new package is never left out.
var groups = []struct {
	name  string
	roots []string
}{
	{"api", []string{"strait/internal/api"}},
	{"engine", []string{
		"strait/internal/queue", "strait/internal/runs", "strait/internal/scheduler",
		"strait/internal/store", "strait/internal/worker", "strait/internal/workflow",
	}},
	{"cmd", []string{"strait/cmd"}},
}

const restGroup = "rest"

func groupOf(importPath string) string {
	for _, g := range groups {
		for _, root := range g.roots {
			if importPath == root || strings.HasPrefix(importPath, root+"/") {
				return g.name
			}
		}
	}
	return restGroup
}

// grouped splits packages into the groups that have any, rest last.
func grouped(packages []string) []Group {
	members := make(map[string][]string)
	for _, name := range packages {
		g := groupOf(name)
		members[g] = append(members[g], name)
	}
	names := make([]string, 0, len(groups)+1)
	for _, g := range groups {
		names = append(names, g.name)
	}
	var out []Group
	for _, name := range append(names, restGroup) {
		if len(members[name]) > 0 {
			out = append(out, Group{Name: name, Packages: strings.Join(members[name], " ")})
		}
	}
	return out
}

// fewPackages is the most packages one job tests without splitting them.
const fewPackages = 20

// changedGroups is the shards of the unit tests of a change.
func changedGroups(packages []string) []Group {
	if len(packages) == 0 {
		return []Group{}
	}
	if len(packages) <= fewPackages {
		return []Group{{Name: "all", Packages: strings.Join(packages, " ")}}
	}
	return grouped(packages)
}

// lintGroups is the golangci-lint shards: directory patterns rather than package
// lists, so that a build context that excludes a whole package skips it.
func (g graph) lintGroups() []Group {
	members := make(map[string]map[string]bool)
	for _, p := range slices.Concat(g.plain, g.tagged) {
		group := groupOf(p.ImportPath)
		parts := strings.Split(p.Dir, "/")
		pattern := "./" + strings.Join(parts[:min(len(parts), 2)], "/") + "/..."
		if p.Dir == "." {
			pattern = "."
		}
		// cmd is too small for its own lint job.
		if group == "cmd" {
			group = restGroup
		}
		if members[group] == nil {
			members[group] = make(map[string]bool)
		}
		members[group][pattern] = true
	}
	out := make([]Group, 0, len(members))
	for _, name := range slices.Sorted(maps.Keys(members)) {
		out = append(out, Group{Name: name, Packages: strings.Join(slices.Sorted(maps.Keys(members[name])), " ")})
	}
	return out
}
