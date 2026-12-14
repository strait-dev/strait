package main

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// specsJob checks every TLA+ model of specs/. It takes minutes, so it runs on a
// full run and on a pull request that changes a model or code a model names.
const specsJob = "specs"

// isSpecInput reports whether a file can change what the specs job finds: a
// model, what checks it, or the workflow of the job.
func isSpecInput(path string) bool {
	if strings.HasSuffix(path, ".md") {
		return false
	}
	return under(moduleRoot+"/specs/", moduleRoot+"/internal/testutil/tracelog/")(path) ||
		oneOf(path, moduleRoot+"/scripts/check-specs.sh", ".github/workflows/specs.yml")
}

// touchesSpecs reports whether a pull request changes one of those files. Without
// a list of its changes it may.
func touchesSpecs(changed []string, known bool) bool {
	return !known || anyOf(changed, isSpecInput)
}

// addModels starts the specs job of a pull request that changes code a model
// names.
func (s *selection) addModels(named bool) {
	if named && s.Blocked == "" {
		s.Run[specsJob] = true
	}
}

// modelNames is the code the README files of the models name: files from the
// module, and Go names by their last part, each with the parts before it. A name
// without a package or type has an empty one.
type modelNames struct {
	files map[string]bool
	names map[string][]string
}

var (
	quoted   = regexp.MustCompile("`([^`]+)`")
	codeFile = regexp.MustCompile(`^internal/[\w./-]+\.go$`)
	// codeName is a name such as reapStale or store.ReceiveSpawnWait. A word of
	// a model has no capital after its first letter, or is harmless to match.
	codeName   = regexp.MustCompile(`^(?:\w+\.)*\w+(?:\(\))?$`)
	innerUpper = regexp.MustCompile(`[a-z0-9][A-Z]|\.\w*[A-Z]`)
)

func readModelNames(module string) (modelNames, error) {
	found := modelNames{files: make(map[string]bool), names: make(map[string][]string)}
	pages, err := filepath.Glob(filepath.Join(module, "specs", "*", "README.md"))
	if err != nil {
		return found, fmt.Errorf("find the pages of the models: %w", err)
	}
	if len(pages) == 0 {
		return found, errors.New("no model has a README")
	}
	for _, page := range pages {
		body, err := os.ReadFile(page) //nolint:gosec // a page of this repository, found by its pattern
		if err != nil {
			return found, fmt.Errorf("read the page of a model: %w", err)
		}
		for line := range strings.Lines(string(body)) {
			// The tables say which code an action stands for.
			if strings.HasPrefix(line, "|") {
				found.add(line)
			}
		}
	}
	return found, nil
}

func (m modelNames) add(line string) {
	for _, match := range quoted.FindAllStringSubmatch(line, -1) {
		word := match[1]
		switch {
		case codeFile.MatchString(word):
			m.files[word] = true
		case codeName.MatchString(word) && innerUpper.MatchString(word):
			parts := strings.Split(strings.TrimSuffix(word, "()"), ".")
			last, owner := parts[len(parts)-1], ""
			if len(parts) > 1 {
				owner = parts[len(parts)-2]
			}
			m.names[last] = append(m.names[last], owner)
		}
	}
}

// changedBy reports whether one of the changed files declares a function or type
// that a model names. A file that is gone is not read: code that moved is in
// another changed file, and the check of the spec pages fails on code that is in
// none.
func (m modelNames) changedBy(module string, changed []string) (bool, error) {
	for _, path := range changed {
		file, inModule := strings.CutPrefix(path, moduleRoot+"/")
		if !inModule || !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			continue
		}
		if m.files[file] {
			return true, nil
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), filepath.Join(module, filepath.FromSlash(file)), nil, parser.SkipObjectResolution)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("read a changed file: %w", err)
		}
		if slices.ContainsFunc(parsed.Decls, func(d ast.Decl) bool { return m.name(parsed.Name.Name, d) }) {
			return true, nil
		}
	}
	return false, nil
}

// name reports whether a model names what decl declares in the package pkg.
func (m modelNames) name(pkg string, decl ast.Decl) bool {
	named := func(name, receiver string) bool {
		return slices.ContainsFunc(m.names[name], func(owner string) bool {
			return owner == "" || owner == pkg || owner == receiver
		})
	}
	switch d := decl.(type) {
	case *ast.FuncDecl:
		return named(d.Name.Name, receiverName(d))
	case *ast.GenDecl:
		return slices.ContainsFunc(d.Specs, func(s ast.Spec) bool {
			t, ok := s.(*ast.TypeSpec)
			return ok && named(t.Name.Name, "")
		})
	}
	return false
}

// receiverName is the type a method belongs to, and empty for a function.
func receiverName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return ""
	}
	typ := fn.Recv.List[0].Type
	for {
		switch t := typ.(type) {
		case *ast.StarExpr:
			typ = t.X
		case *ast.IndexExpr:
			typ = t.X
		case *ast.IndexListExpr:
			typ = t.X
		case *ast.Ident:
			return t.Name
		default:
			return ""
		}
	}
}
