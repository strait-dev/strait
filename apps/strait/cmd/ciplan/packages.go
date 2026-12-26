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
const allTags = "integration,crash,loadtest,longtest,planetscale"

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
	for i := range g.plain {
		p := &g.plain[i]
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
	for i := range plain {
		p := &plain[i]
		for _, f := range p.testFiles() {
			inPlain[p.ImportPath+"/"+f] = true
		}
	}
	var names []string
	for i := range integration {
		p := &integration[i]
		if slices.ContainsFunc(p.testFiles(), func(f string) bool { return !inPlain[p.ImportPath+"/"+f] }) {
			names = append(names, p.ImportPath)
		}
	}
	slices.Sort(names)
	return names
}

// readers are the packages whose tests read files that are no source of theirs:
// outside the module, or in a directory of it that holds no package. Markdown
// starts no Go job, as the docs checks of the static job cover it, unless it is
// one of loadedDocs.
// Packages more than one reader names.
const (
	apiPkg       = "strait/internal/rest"
	ciplanPkg    = "strait/cmd/ciplan"
	configPkg    = "strait/internal/config"
	straitPkg    = "strait/cmd/strait"
	telemetryPkg = "strait/internal/telemetry"

	docscheckPkg = "strait/internal/docscheck"
)

// importsDoc holds the table of allowed imports, which a test compares with the
// rules.
const importsDoc = moduleRoot + "/docs/architecture/overview.md"

// The CI and testing pages hold lists that the tests of this command compare
// with the workflows.
const (
	ciDoc      = moduleRoot + "/docs/contributing/ci.md"
	testingDoc = moduleRoot + "/docs/testing.md"
)

// loadedDocs are the Markdown pages a unit test loads. Each has a reader.
var loadedDocs = []string{importsDoc, ciDoc, testingDoc}

// repositoryScans are the packages whose tests walk the whole repository: the
// service image pins and the references to removed services.
var repositoryScans = []string{docscheckPkg, "strait/internal/events"}

var readers = []struct {
	match    func(string) bool
	packages []string
}{
	{func(p string) bool { return oneOf(p, importsDoc) }, []string{"strait/internal/depguardcheck"}},
	{func(p string) bool { return oneOf(p, ciDoc, testingDoc) }, []string{ciplanPkg}},
	{under(moduleRoot + "/monitoring/"), []string{docscheckPkg, telemetryPkg}},
	{under("packages/monitoring/"), []string{telemetryPkg}},
	{under(moduleRoot + "/specs/"), []string{docscheckPkg, "strait/internal/domain"}},
	{
		func(p string) bool { return oneOf(p, moduleRoot+"/testdata/signing-vectors.json") },
		[]string{"strait/internal/crypto"},
	},
	{isComposeInput, []string{straitPkg, configPkg, "strait/internal/events"}},
	{func(p string) bool { return oneOf(p, ".env.example") }, []string{configPkg, straitPkg}},
	{under("apps/docs/examples/"), []string{apiPkg}},
	// The runbooks the alert rules link to.
	{under("apps/docs/operations/", "apps/docs/guides/"), []string{telemetryPkg}},
	{func(p string) bool { return oneOf(p, "apps/docs/concepts/webhooks.mdx") }, []string{"strait/internal/webhook"}},
	{
		func(p string) bool { return oneOf(p, "apps/docs/configuration/environment-variables.mdx") },
		[]string{configPkg},
	},
	{
		func(p string) bool { return oneOf(p, "apps/docs/api-reference/openapi.json") },
		[]string{"strait/scripts/dump-openapi"},
	},
	// The worker protocol: its generated docs tables, its fixtures and the released baseline.
	{under("apps/docs/reference/"), []string{"strait/cmd/protocompat"}},
	{under(moduleRoot + "/testdata/protocol/"), []string{"strait/cmd/protocompat", "strait/internal/workers/protocol"}},
	// The dashboard server's environment is checked against the compose files.
	{under("apps/app/"), []string{straitPkg}},
	{under("apps/app/", "packages/"), repositoryScans},
	{func(p string) bool { return strings.HasPrefix(p, "scripts/") && strings.HasSuffix(p, ".sh") }, repositoryScans},
	{
		func(p string) bool { return oneOf(p, "release-please-config.json", moduleRoot+"/deadcode.allow") },
		[]string{ciplanPkg},
	},
	{func(p string) bool { return oneOf(p, "lefthook.yml") }, []string{apiPkg}},
	{under(".github/"), []string{
		ciplanPkg, "strait/cmd/testtimings", apiPkg, docscheckPkg,
	}},
	{under(moduleRoot+"/test/loadtest/", moduleRoot+"/scripts/"), []string{ciplanPkg}},
	// The length of the capacity job's ramp, and which load tests need a server,
	// are read from these files.
	{under(moduleRoot + "/internal/loadtest/"), []string{ciplanPkg}},
	{
		func(p string) bool { return oneOf(p, moduleRoot+"/.golangci.yml") },
		[]string{"strait/internal/depguardcheck", "strait/internal/httputil"},
	},
}

// affected is the packages with unit tests that a change can break: those the
// changed files belong to, everything that imports them, everything whose tests
// import any of those, and the packages whose tests read the changed files. A
// module file that belongs to no package and has no reader selects them all.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // one closure computation over the package graph
func (g graph) affected(changed []string) []string {
	byDir := make(map[string]string)
	byOrder := slices.Concat(g.tagged, g.plain)
	for i := range byOrder {
		p := &byOrder[i]
		byDir[p.Dir] = p.ImportPath
	}

	hit := make(map[string]bool)
	extra := make(map[string]bool)
	for _, file := range changed {
		// Documentation, as opposed to a markdown file a test loads.
		if strings.HasSuffix(file, ".md") && !strings.Contains(file, "/testdata/") && !slices.Contains(loadedDocs, file) {
			continue
		}
		read := false
		for _, r := range readers {
			if r.match(file) {
				read = true
				for _, name := range r.packages {
					extra[name] = true
				}
			}
		}
		rel, inModule := strings.CutPrefix(file, moduleRoot+"/")
		if !inModule {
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
		case strings.HasSuffix(rel, ".go") || !read:
			// A Go file of no known package, such as the last file of a deleted
			// one, or a file that nothing says who reads.
			return g.tested()
		}
	}

	all := slices.Concat(g.plain, g.tagged)
	for grew := true; grew; {
		grew = false
		for i := range all {
			p := &all[i]
			if !hit[p.ImportPath] && slices.ContainsFunc(p.Imports, func(i string) bool { return hit[i] }) {
				hit[p.ImportPath], grew = true, true
			}
		}
	}
	// A test import breaks that package's tests, not the packages that import it.
	direct := maps.Clone(hit)
	for i := range all {
		p := &all[i]
		imports := slices.Concat(p.TestImports, p.XTestImports)
		if slices.ContainsFunc(imports, func(i string) bool { return direct[i] }) {
			hit[p.ImportPath] = true
		}
	}
	maps.Copy(hit, extra)

	return slices.DeleteFunc(g.tested(), func(name string) bool { return !hit[name] })
}
