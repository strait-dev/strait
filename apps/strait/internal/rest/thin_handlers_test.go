package rest

import (
	"go/ast"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const thinHandlersList = "testdata/thin_handlers.txt"

// A handler decodes, calls one module and encodes. What stands in the way of that today is listed, one line each,
// and the list only gets shorter: STRAIT_UPDATE_GOLDEN takes lines out and never puts one in.
func TestHandlersGetThinner(t *testing.T) {
	t.Parallel()
	text, err := os.ReadFile(thinHandlersList)
	require.NoError(t, err)
	listed := strings.Split(strings.TrimSpace(string(text)), "\n")
	require.True(t, slices.IsSorted(listed))

	found := map[string]token.Position{}
	fset, files := apiSources(t)
	for _, file := range files {
		for name, pos := range thickness(file) {
			found[name] = fset.Position(pos)
		}
	}
	if os.Getenv("STRAIT_UPDATE_GOLDEN") != "" {
		listed = lo.Filter(listed, func(name string, _ int) bool { _, ok := found[name]; return ok })
		require.NoError(t, os.WriteFile(thinHandlersList, []byte(strings.Join(listed, "\n")+"\n"), 0o600))
	}

	for id, want := range map[string]struct {
		kinds  []string
		advice string
	}{
		"REST-001 a handler decodes, calls a module and encodes": {
			[]string{"import", "method", "store"},
			"a new area is a type of its own that takes its module or its part of the store (area.go), and rest imports no further module",
		},
		"REST-002 no handler branches on the status of a run": {
			[]string{"status"}, "the module that owns the run decides what its status allows",
		},
	} {
		t.Run(id, func(t *testing.T) {
			t.Parallel()
			of := func(name string) bool { kind, _, _ := strings.Cut(name, " "); return slices.Contains(want.kinds, kind) }
			for name, at := range found {
				if of(name) {
					assert.Contains(t, listed, name, "%s: %s", at, want.advice)
				}
			}
			for _, name := range listed {
				if of(name) {
					assert.Contains(t, found, name, "it is gone: take it out of %s", thinHandlersList)
				}
			}
		})
	}
}

// thickness is what file holds beyond decoding and encoding: the modules and the database drivers it imports, its
// methods on Server, whether it reaches the store through Server, and the functions that look at the status of a run.
func thickness(file *ast.File) map[string]token.Pos {
	out := map[string]token.Pos{}
	for _, spec := range file.Imports {
		path, _ := strconv.Unquote(spec.Path.Value)
		if strings.HasPrefix(path, "strait/") {
			out["import "+path] = spec.Pos()
		}
		if strings.HasPrefix(path, "github.com/jackc/") || path == "database/sql" {
			out["import "+path] = spec.Pos()
		}
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok {
			continue
		}
		name := fn.Name.Name
		onServer := fn.Recv != nil && len(fn.Recv.List) == 1 && isServer(fn.Recv.List[0].Type)
		if onServer {
			out["method "+name] = fn.Pos()
		}
		ast.Inspect(fn, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.BinaryExpr:
				if (node.Op == token.EQL || node.Op == token.NEQ) && (isRunStatus(node.X) || isRunStatus(node.Y)) {
					out["status "+name] = node.Pos()
				}
			case *ast.CaseClause:
				if slices.ContainsFunc(node.List, isRunStatus) {
					out["status "+name] = node.Pos()
				}
			case *ast.SelectorExpr:
				if node.Sel.Name == "IsFinal" || node.Sel.Name == "IsTerminal" {
					out["status "+name] = node.Pos()
				}
				if on, ok := node.X.(*ast.Ident); ok && onServer && on.Name == "s" && strings.HasSuffix(node.Sel.Name, "Store") {
					out["store "+name] = node.Pos()
				}
			}
			return true
		})
	}
	return out
}

func isServer(expr ast.Expr) bool {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	ident, ok := expr.(*ast.Ident)
	return ok && ident.Name == "Server"
}

func isRunStatus(expr ast.Expr) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	on, ok := sel.X.(*ast.Ident)
	return ok && on.Name == "domain" && (strings.HasPrefix(sel.Sel.Name, "RunState") || strings.HasPrefix(sel.Sel.Name, "WfStatus"))
}
