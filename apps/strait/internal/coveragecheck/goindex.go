package coveragecheck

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
	"sort"
	"strconv"
	"strings"
)

// goLit is a string literal in a Go test file.
type goLit struct {
	Text string
	Line int
}

// goFunc is a top-level test, fuzz, or benchmark function.
type goFunc struct {
	Name  string
	Start int
	End   int
}

// goFile is the part of a parsed Go test file the checks need.
type goFile struct {
	Funcs []goFunc
	// Lits are every string literal in the file, in source order.
	Lits []goLit
	// FuncNames are the names of all top-level functions, for ID matching.
	FuncNames []goName
	// decls holds the line range of every top-level function declaration.
	decls []goFunc
	// vars holds the line range of every top-level var, const, or type
	// declaration, where table-driven tests keep their scenario names.
	vars []goFunc
}

type goName struct {
	Name string
	Line int
}

// funcAt returns the test function whose lines contain line.
func (f *goFile) funcAt(line int) (goFunc, bool) {
	for _, fn := range f.Funcs {
		if line >= fn.Start && line <= fn.End {
			return fn, true
		}
	}
	return goFunc{}, false
}

// litsFor returns the literals that count as the name of fn: those inside it
// and those outside every function (package-level tables).
func (f *goFile) litsFor(fn goFunc) []goLit {
	var out []goLit
	for _, l := range f.Lits {
		if (l.Line >= fn.Start && l.Line <= fn.End) || !f.insideAnyFunc(l.Line) {
			out = append(out, l)
		}
	}
	return out
}

// declCarries reports whether line is inside a top-level var or const
// declaration and a string literal on that line names id.
func (f *goFile) declCarries(line int, id string) bool {
	in := false
	for _, v := range f.vars {
		if line >= v.Start && line <= v.End {
			in = true
			break
		}
	}
	if !in {
		return false
	}
	re := idWordRe(id)
	for _, l := range f.Lits {
		if l.Line == line && re.MatchString(l.Text) {
			return true
		}
	}
	return false
}

func (f *goFile) insideAnyFunc(line int) bool {
	for _, n := range f.decls {
		if line >= n.Start && line <= n.End {
			return true
		}
	}
	return false
}

// goIndex lazily parses Go test files under a source root.
type goIndex struct {
	root  string
	files map[string]*goFile
	errs  map[string]error
}

func newGoIndex(root string) *goIndex {
	return &goIndex{root: root, files: map[string]*goFile{}, errs: map[string]error{}}
}

// file parses the Go file at rel (a path under the source root) once.
func (g *goIndex) file(rel string) (*goFile, error) {
	if f, ok := g.files[rel]; ok {
		return f, g.errs[rel]
	}
	f, err := parseGoFile(filepath.Join(g.root, filepath.FromSlash(rel)))
	g.files[rel], g.errs[rel] = f, err
	return f, err
}

func parseGoFile(path string) (*goFile, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	af, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", filepath.Base(path), err)
	}
	f := &goFile{}
	for _, d := range af.Decls {
		if gd, isGen := d.(*ast.GenDecl); isGen {
			f.vars = append(f.vars, goFunc{Start: fset.Position(gd.Pos()).Line, End: fset.Position(gd.End()).Line})
			continue
		}
		fd, ok := d.(*ast.FuncDecl)
		if !ok {
			continue
		}
		start, end := fset.Position(fd.Pos()).Line, fset.Position(fd.End()).Line
		f.FuncNames = append(f.FuncNames, goName{Name: fd.Name.Name, Line: start})
		f.decls = append(f.decls, goFunc{Name: fd.Name.Name, Start: start, End: end})
		if fd.Recv == nil && isTestFuncName(fd.Name.Name) {
			f.Funcs = append(f.Funcs, goFunc{Name: fd.Name.Name, Start: start, End: end})
		}
	}
	ast.Inspect(af, func(n ast.Node) bool {
		bl, ok := n.(*ast.BasicLit)
		if !ok || bl.Kind != token.STRING {
			return true
		}
		text, uerr := strconv.Unquote(bl.Value)
		if uerr != nil {
			text = bl.Value
		}
		f.Lits = append(f.Lits, goLit{Text: text, Line: fset.Position(bl.Pos()).Line})
		return true
	})
	return f, nil
}

// isTestFuncName reports whether name is a Test, Fuzz, or Benchmark function
// name: the keyword alone, or followed by something that is not lower case.
func isTestFuncName(name string) bool {
	for _, kw := range []string{"Test", "Fuzz", "Benchmark"} {
		if rest, ok := strings.CutPrefix(name, kw); ok {
			return rest == "" || rest[0] < 'a' || rest[0] > 'z'
		}
	}
	return false
}

// carriesID reports whether the function's name or its literals name id.
func carriesID(f *goFile, fn goFunc, id string) bool {
	if funcNameHasID(fn.Name, id) {
		return true
	}
	re := idWordRe(id)
	for _, l := range f.litsFor(fn) {
		if re.MatchString(l.Text) {
			return true
		}
	}
	return false
}

func idWordRe(id string) *regexp.Regexp {
	return regexp.MustCompile(`(^|[^A-Za-z0-9-])` + regexp.QuoteMeta(id) + `($|[^0-9])`)
}

// funcNameHasID matches Go names like TestRUNS014_Retries or TestRUNS_014.
func funcNameHasID(name, id string) bool {
	sm := idRe.FindStringSubmatch(id)
	if sm == nil {
		return false
	}
	prefix, num := sm[1], sm[2]
	for _, form := range []string{prefix + num, prefix + "_" + num} {
		i := strings.Index(name, form)
		for i >= 0 {
			end := i + len(form)
			if end >= len(name) || name[end] < '0' || name[end] > '9' {
				return true
			}
			next := strings.Index(name[i+1:], form)
			if next < 0 {
				break
			}
			i += 1 + next
		}
	}
	return false
}

// testIDHit is one scenario ID found in a Go test file.
type testIDHit struct {
	ID   string
	File string
	Line int
}

// scanTestIDs walks the source root for *_test.go files and returns every
// scenario ID with a known prefix found in a string literal or a function
// name. Files that do not contain a candidate are not parsed.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // one directory walk with its filters
func (g *goIndex) scanTestIDs(prefixes []string) ([]testIDHit, error) {
	if len(prefixes) == 0 {
		return nil, nil
	}
	sorted := append([]string(nil), prefixes...)
	sort.Slice(sorted, func(i, j int) bool { return len(sorted[i]) > len(sorted[j]) })
	quoted := make([]string, len(sorted))
	for i, p := range sorted {
		quoted[i] = regexp.QuoteMeta(p)
	}
	alt := strings.Join(quoted, "|")
	raw := regexp.MustCompile(`(?:` + alt + `)[-_]?\d{3}`)
	idInText := regexp.MustCompile(`(?:^|[^A-Za-z0-9-])((?:` + alt + `)-\d{3})(?:[^0-9]|$)`)
	idInFunc := regexp.MustCompile(`(` + alt + `)_?(\d{3})(?:[^0-9]|$)`)

	var hits []testIDHit
	err := filepath.WalkDir(g.root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if path != g.root && (strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "node_modules" || name == "vendor" || name == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		data, readErr := os.ReadFile(path) // #nosec G122 -- the walk reads the repository tree its caller names, not an attacker-writable directory
		if readErr != nil {
			return readErr
		}
		if !raw.Match(data) {
			return nil
		}
		rel, relErr := filepath.Rel(g.root, path)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		f, perr := g.file(rel)
		if perr != nil {
			return nil //nolint:nilerr // an unparsable test file is reported by the compiler, not here
		}
		for _, l := range f.Lits {
			for _, sm := range idInText.FindAllStringSubmatch(l.Text, -1) {
				hits = append(hits, testIDHit{ID: sm[1], File: rel, Line: l.Line})
			}
		}
		for _, n := range f.FuncNames {
			if !isTestFuncName(n.Name) {
				continue
			}
			for _, sm := range idInFunc.FindAllStringSubmatch(n.Name, -1) {
				hits = append(hits, testIDHit{ID: sm[1] + "-" + sm[2], File: rel, Line: n.Line})
			}
		}
		return nil
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return hits, fmt.Errorf("scan %s: %w", g.root, err)
	}
	return hits, nil
}
