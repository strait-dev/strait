package rest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// apiSources parses the package's own files, tests left out.
func apiSources(t *testing.T) (*token.FileSet, []*ast.File) {
	t.Helper()
	entries, err := os.ReadDir(".")
	require.NoError(t, err)

	fset := token.NewFileSet()
	var files []*ast.File
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		files = append(files, file)
	}
	require.NotEmpty(t, files)
	return fset, files
}

// A handler states which area of the store it uses by reaching it through that
// area's accessor. The composed store is for what takes it whole.
func TestHandlersReachTheStoreByArea(t *testing.T) {
	t.Parallel()

	t.Run("REST-420 no method is called on the composed store", func(t *testing.T) {
		t.Parallel()
		methods := map[string]bool{}
		for method := range reflect.TypeFor[APIStore]().Methods() {
			methods[method.Name] = true
		}
		require.NotEmpty(t, methods)

		fset, files := apiSources(t)
		for _, file := range files {
			ast.Inspect(file, func(node ast.Node) bool {
				sel, ok := node.(*ast.SelectorExpr)
				if !ok || !methods[sel.Sel.Name] {
					return true
				}
				if on, ok := sel.X.(*ast.SelectorExpr); ok && on.Sel.Name == "store" {
					assert.Fail(t, "call it through the area's accessor", "%s: .store.%s", fset.Position(sel.Pos()), sel.Sel.Name)
				}
				return true
			})
		}
	})
}

// APIStore and AnalyticsStore are compositions. Postgres is proved to answer each part of
// the first when the package compiles, and ClickHouse each part of the second.
func TestStoreAreasAreCheckedAgainstTheirBackend(t *testing.T) {
	t.Parallel()

	t.Run("REST-421 each area is embedded and asserted", func(t *testing.T) {
		t.Parallel()
		_, files := apiSources(t)
		asserted := map[string]string{}
		compositions := map[string]*ast.InterfaceType{}
		for _, file := range files {
			ast.Inspect(file, func(node ast.Node) bool {
				switch spec := node.(type) {
				case *ast.TypeSpec:
					if iface, ok := spec.Type.(*ast.InterfaceType); ok && (spec.Name.Name == "APIStore" || spec.Name.Name == "AnalyticsStore") {
						compositions[spec.Name.Name] = iface
					}
				case *ast.ValueSpec:
					if name, ok := spec.Type.(*ast.Ident); ok && len(spec.Names) == 1 && spec.Names[0].Name == "_" {
						asserted[name.Name] = nilBackend(spec.Values)
					}
				}
				return true
			})
		}

		require.Len(t, compositions, 2)
		backends := map[string]string{"APIStore": "store.Queries", "AnalyticsStore": "clickhouse.AnalyticsStore"}
		for composition, iface := range compositions {
			backend := backends[composition]
			require.NotEmpty(t, iface.Methods.List)
			for _, member := range iface.Methods.List {
				embedded, ok := member.Type.(*ast.Ident)
				if !assert.True(t, ok && len(member.Names) == 0, "%s declares a method of its own: add it to an area", composition) {
					continue
				}
				assert.Equal(t, backend, asserted[embedded.Name], "%s embeds %s, which has no `var _ %s = (*%s)(nil)`", composition, embedded.Name, embedded.Name, backend)
			}
		}
	})
}

// nilBackend returns the package and type of a (*pkg.Type)(nil), or an empty string.
func nilBackend(values []ast.Expr) string {
	if len(values) != 1 {
		return ""
	}
	call, ok := values[0].(*ast.CallExpr)
	if !ok {
		return ""
	}
	paren, ok := call.Fun.(*ast.ParenExpr)
	if !ok {
		return ""
	}
	star, ok := paren.X.(*ast.StarExpr)
	if !ok {
		return ""
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok {
		return ""
	}
	return pkg.Name + "." + sel.Sel.Name
}
