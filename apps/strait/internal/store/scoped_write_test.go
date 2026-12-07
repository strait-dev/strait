package store

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	writeSQL = regexp.MustCompile(`(?i)\b(INSERT\s+INTO|UPDATE\s+[a-z_]+(\s+(AS\s+)?[a-z]+)?\s+SET|DELETE\s+FROM|FOR\s+(NO\s+KEY\s+)?UPDATE)\b`)
	// readName is how a method that only reads is named.
	readName = regexp.MustCompile(`^([Gg]et|[Ll]ist|Lookup|[Cc]ount|[Ss]um|Is|Has|Open|runsInScope|requireRunsInScope|environmentChain|RunJobID|TriggerKeyRunID|ApprovedCostBudgets|CostBudgetsForJob)`)
	// bindsItself sets its scope in a transaction of its own: both purges remove
	// the rows of a project that no longer reads as live.
	bindsItself = []string{"forWrite", "PurgeProjectBatch", "PurgeRecordBatch"}
)

// TestScopedWritesBind keeps a write that takes a scope from reaching the
// database without that project bound for row level security.
func TestScopedWritesBind(t *testing.T) {
	t.Parallel()

	type method struct {
		binds, writes bool
		passesScopeTo []string
	}
	methods := map[string]method{}
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || fn.Body == nil {
				continue
			}
			scope := ""
			for _, param := range fn.Type.Params.List {
				if ident, ok := param.Type.(*ast.Ident); ok && len(param.Names) == 1 &&
					(ident.Name == "ProjectScope" || ident.Name == "TenantScope" || ident.Name == "Scope") {
					scope = param.Names[0].Name
				}
			}
			if receiver, ok := fn.Recv.List[0].Type.(*ast.StarExpr); !ok || scope == "" ||
				receiver.X.(*ast.Ident).Name != "Queries" {
				continue
			}
			var m method
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				switch n := node.(type) {
				case *ast.BasicLit:
					m.writes = m.writes || n.Kind == token.STRING && writeSQL.MatchString(n.Value)
				case *ast.CallExpr:
					selector, ok := n.Fun.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					m.binds = m.binds || selector.Sel.Name == "forWrite"
					if slices.ContainsFunc(n.Args, func(arg ast.Expr) bool {
						ident, ok := arg.(*ast.Ident)
						return ok && ident.Name == scope
					}) {
						m.passesScopeTo = append(m.passesScopeTo, selector.Sel.Name)
					}
				}
				return true
			})
			methods[fn.Name.Name] = m
		}
	}
	require.Greater(t, len(methods), 80)

	var bound func(name string, seen map[string]bool) bool
	bound = func(name string, seen map[string]bool) bool {
		m, ok := methods[name]
		if !ok || seen[name] {
			return false
		}
		seen[name] = true
		return m.binds || slices.ContainsFunc(m.passesScopeTo, func(next string) bool { return bound(next, seen) })
	}

	for name, m := range methods {
		t.Run("DB-025 "+name, func(t *testing.T) {
			t.Parallel()
			switch {
			case slices.Contains(bindsItself, name):
			case m.writes:
				assert.True(t, m.binds, "%s writes or locks rows: take its project from q.forWrite", name)
			case !bound(name, map[string]bool{}):
				assert.Regexp(t, readName, name, "%s takes a scope and is not named as a read: take its project from q.forWrite", name)
			}
		})
	}
}

// A caller's batch or copy cannot travel inside the bind, so a bound
// transaction refuses both instead of sending them under the caller's scope.
func TestBoundTransactionRefusesWhatItCannotBind(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	bound := New(&fakeTx{}).boundTo(unitScopeProjectID)
	tx, ok := bound.db.(pgx.Tx)
	require.True(t, ok)

	t.Run("DB-025 a batch is refused", func(t *testing.T) {
		t.Parallel()
		assert.ErrorIs(t, tx.SendBatch(ctx, &pgx.Batch{}).Close(), errCannotBind)
	})
	t.Run("DB-025 a copy is refused", func(t *testing.T) {
		t.Parallel()
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"job_groups"}, nil, nil)
		assert.ErrorIs(t, err, errCannotBind)
	})
}
