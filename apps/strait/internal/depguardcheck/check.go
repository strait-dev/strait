package depguardcheck

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Finding is one way the tree, the allow-list, or the configuration breaks the
// rules.
type Finding struct {
	File    string
	Line    int
	Rule    string
	Message string
}

// String formats a finding as "file:line [rule] message".
func (f Finding) String() string {
	loc := f.File
	if f.Line > 0 {
		loc = fmt.Sprintf("%s:%d", f.File, f.Line)
	}
	return fmt.Sprintf("%s [%s] %s", loc, f.Rule, f.Message)
}

// The rules findings carry when no unit rule applies.
const (
	staleRule  = "allow-list"
	configRule = "config"
	sqlRule    = "cmd-wiring-only"
)

// Import is one import of one source file.
type Import struct {
	File string
	Line int
	Path string
}

// source is what the check reads from one Go file.
type source struct {
	imports []Import
	// sql holds the lines of string literals that read like SQL statements.
	sql []int
}

var sqlStatementRe = regexp.MustCompile(`(?is)^\s*(select\s.+\sfrom\s|insert\s+into\s|update\s+\S+\s+set\s|delete\s+from\s|with\s+\S+\s+as\s*\()`)

// scan parses the Go files under the cmd and internal directories of root,
// keyed by slash separated path relative to root. Exempt files are skipped.
//
//nolint:cyclop,gocognit,gocyclo // one directory walk with its filters
func scan(root string) (map[string]source, error) {
	out := map[string]source{}
	fset := token.NewFileSet()
	for _, top := range []string{"cmd", "internal"} {
		dir := filepath.Join(root, top)
		if _, err := os.Stat(dir); err != nil {
			continue
		}
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			name := d.Name()
			if d.IsDir() {
				if path != dir && (name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(name, ".go") {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return fmt.Errorf("relative path of %s: %w", path, err)
			}
			rel = filepath.ToSlash(rel)
			if Exempt(rel) {
				return nil
			}
			src, err := parseSource(fset, path, rel)
			if err != nil {
				return err
			}
			out[rel] = src
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("scan %s: %w", dir, err)
		}
	}
	return out, nil
}

func parseSource(fset *token.FileSet, path, rel string) (source, error) {
	file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
	if err != nil {
		return source{}, fmt.Errorf("parse %s: %w", rel, err)
	}
	var src source
	for _, spec := range file.Imports {
		imp, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return source{}, fmt.Errorf("unquote import in %s: %w", rel, err)
		}
		src.imports = append(src.imports, Import{File: rel, Line: fset.Position(spec.Pos()).Line, Path: imp})
	}
	if !strings.HasPrefix(rel, "cmd/strait/") {
		return src, nil
	}
	ast.Inspect(file, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		if value, err := strconv.Unquote(lit.Value); err == nil && sqlStatementRe.MatchString(value) {
			src.sql = append(src.sql, fset.Position(lit.Pos()).Line)
		}
		return true
	})
	return src, nil
}

// Check reads the source tree at root and returns every import the rules and the
// allow-list do not permit, every allow-list entry that no longer matches an
// import, and every SQL statement in cmd/strait. It does not read the
// configuration file; see CheckConfig.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // one finding per way an import or the list can be wrong
func Check(root string, units []Unit, edges []Edge) ([]Finding, error) {
	sources, err := scan(root)
	if err != nil {
		return nil, err
	}
	allow := map[string]bool{}
	for _, e := range edges {
		allow[e.Key()] = true
	}
	used := map[string]bool{}
	var out []Finding

	files := make([]string, 0, len(sources))
	for f := range sources {
		files = append(files, f)
	}
	slices.Sort(files)

	for _, file := range files {
		src := sources[file]
		for _, line := range src.sql {
			out = append(out, Finding{File: file, Line: line, Rule: sqlRule, Message: "cmd/strait holds wiring only: move this SQL to internal/store"})
		}
		if strings.HasPrefix(file, "cmd/") {
			out = append(out, checkCommand(file, src)...)
			continue
		}
		unit, ok := unitFor(units, file)
		if !ok {
			out = append(out, Finding{File: file, Line: 1, Rule: unlistedRule, Message: "this package has no import rule: add it to the allowed edges in internal/depguardcheck and " + overviewDoc})
			continue
		}
		for _, imp := range src.imports {
			permitted := unit.Permits(imp.Path)
			key := unit.Dir + " " + imp.Path
			if allow[key] && !permitted {
				used[key] = true
				continue
			}
			if permitted {
				continue
			}
			msg := edgeMessage(unit)
			if strings.HasPrefix(imp.Path, pgxPrefix) {
				msg = driverMessage
			}
			out = append(out, Finding{File: file, Line: imp.Line, Rule: unit.Name, Message: fmt.Sprintf("import %q is not allowed: %s", imp.Path, msg)})
		}
	}

	for _, e := range edges {
		if !used[e.Key()] {
			out = append(out, Finding{File: AllowListFile, Line: e.Line, Rule: staleRule, Message: e.Key() + " no longer needs an entry; remove it"})
		}
	}
	return out, nil
}

func checkCommand(file string, src source) []Finding {
	if slices.Contains(WiringFiles(), file) {
		return nil
	}
	var out []Finding
	for _, imp := range src.imports {
		store := imp.Path == modulePath+"/internal/store" || strings.HasPrefix(imp.Path, modulePath+"/internal/store/")
		if store || strings.HasPrefix(imp.Path, pgxPrefix) {
			out = append(out, Finding{File: file, Line: imp.Line, Rule: sqlRule, Message: fmt.Sprintf("import %q is not allowed: cmd holds wiring only", imp.Path)})
		}
	}
	return out
}

// CheckConfig reports a configuration whose depguard block differs from what the
// units and the allow-list generate.
func CheckConfig(config string, units []Unit, edges []Edge) []Finding {
	block, err := Block(config)
	if err != nil {
		return []Finding{{File: ConfigFile, Rule: configRule, Message: err.Error()}}
	}
	if block != Generate(units, edges) {
		return []Finding{{File: ConfigFile, Rule: configRule, Message: "the depguard block is out of date; run `go run ./cmd/depguardcheck -write`"}}
	}
	return nil
}
