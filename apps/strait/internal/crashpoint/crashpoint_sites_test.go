package crashpoint

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const importPath = "strait/internal/crashpoint"

// pointConstants reads crashpoint.go and returns each constant declared as a
// Point, by identifier, with its string value.
func pointConstants(t *testing.T) map[string]Point {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "crashpoint.go", nil, parser.SkipObjectResolution)
	require.NoError(t, err)
	out := make(map[string]Point)
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok || len(vs.Names) != 1 || len(vs.Values) != 1 {
				continue
			}
			if typ, ok := vs.Type.(*ast.Ident); !ok || typ.Name != "Point" {
				continue
			}
			lit, ok := vs.Values[0].(*ast.BasicLit)
			require.True(t, ok, "constant %s is not a string literal", vs.Names[0].Name)
			val, err := strconv.Unquote(lit.Value)
			require.NoError(t, err)
			out[vs.Names[0].Name] = Point(val)
		}
	}
	return out
}

// hitSites returns, per constant identifier, where the module calls Hit with
// it, and every call that passes anything else.
func hitSites(t *testing.T) (sites map[string][]string, other []string) {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	self, err := filepath.Abs(".")
	require.NoError(t, err)
	sites = make(map[string][]string)
	fset := token.NewFileSet()
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == self || slices.Contains([]string{".git", "node_modules", "testdata"}, d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		alias := ""
		for _, imp := range file.Imports {
			if imp.Path.Value != strconv.Quote(importPath) {
				continue
			}
			alias = "crashpoint"
			if imp.Name != nil {
				alias = imp.Name.Name
			}
		}
		if alias == "" {
			return nil
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			fun, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || fun.Sel.Name != "Hit" {
				return true
			}
			if pkg, ok := fun.X.(*ast.Ident); !ok || pkg.Name != alias {
				return true
			}
			where := fset.Position(call.Pos()).String()
			if len(call.Args) == 1 {
				if sel, ok := call.Args[0].(*ast.SelectorExpr); ok {
					if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == alias {
						sites[sel.Sel.Name] = append(sites[sel.Sel.Name], where)
						return true
					}
				}
			}
			other = append(other, where)
			return true
		})
		return nil
	})
	require.NoError(t, err)
	return sites, other
}

// TestEveryPointHasOneCallSite proves the kill points the harness arms are the
// kill points the engine reaches: every name in Names has exactly one Hit call
// in the module, no call passes a literal or a variable, and no call names a
// constant that Names leaves out. A point with no call site would let a test
// arm a kill that never fires; a second site would make "after the claim"
// mean two places.
func TestEveryPointHasOneCallSite(t *testing.T) {
	t.Parallel()

	constants := pointConstants(t)
	sites, other := hitSites(t)

	assert.Empty(t, other, "Hit must be called with a crashpoint constant")

	byValue := make(map[Point]string, len(constants))
	for ident, val := range constants {
		byValue[val] = ident
	}
	require.Len(t, byValue, len(constants), "two constants share a name")
	assert.ElementsMatch(t, slices.Collect(func(yield func(Point) bool) {
		for _, v := range constants {
			if !yield(v) {
				return
			}
		}
	}), Names(), "Names must list every Point constant")

	for _, name := range Names() {
		ident := byValue[name]
		assert.Len(t, sites[ident], 1, "call sites of %s (%s): %v", ident, name, sites[ident])
	}
	for ident := range sites {
		assert.Contains(t, constants, ident, "Hit is called with %s, which is not a Point constant", ident)
	}
}
