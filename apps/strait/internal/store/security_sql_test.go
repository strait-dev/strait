package store

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var secSQLKeyword = regexp.MustCompile(`(?i)\b(SELECT|INSERT|UPDATE|DELETE|WHERE|ORDER BY|IS DISTINCT FROM|SET LOCAL)\b`)

// secSQLAllowlists names the column allowlists a function must consult before
// it interpolates a patch key into a statement.
var secSQLAllowlists = []string{"allowedColumns", "stateColumns"}

// secSQLConstantOnly names the functions whose statements interpolate a value
// the caller cannot choose: a domain status constant, a fixed ASC or DESC, or
// an identifier quoted by pgx.
var secSQLConstantOnly = map[string]string{
	"ListAuditEvents":       "ORDER BY direction is the literal ASC or DESC chosen from a bool",
	"ListExpiredRuns":       "the status is a domain status constant",
	"ListStaleDequeued":     "the status is a domain status constant",
	"QueueStats":            "every status is a domain status constant",
	"updateRunLedgerFields": "private; its keys are checked against allowedColumns by validateRunStatusFields in each public entry point",
	"ListStaleRuns":         "the status is the domain.StatusExecuting constant",
	"ListDueRuns":           "the status is the domain.StatusDelayed constant",
}

// TestSecuritySQLInterpolation scans every statement the store builds with a
// format string, and fails when it interpolates text from a caller without an
// allowlist check: values must travel as bound parameters.
func TestSecuritySQLInterpolation(t *testing.T) {
	t.Run("SEC-066 SQL built with a format string interpolates only placeholders, integers, and allowlisted columns", func(t *testing.T) {
		files, err := filepath.Glob("*.go")
		require.NoError(t, err)

		sites, checked := 0, 0
		constants := map[string]bool{}
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			src, err := os.ReadFile(path)
			require.NoError(t, err)
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, src, 0)
			require.NoError(t, err)

			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				bodyText := string(src[fset.Position(fn.Body.Pos()).Offset:fset.Position(fn.Body.End()).Offset])
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok || len(call.Args) == 0 {
						return true
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok || sel.Sel.Name != "Sprintf" {
						return true
					}
					lit, ok := call.Args[0].(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						return true
					}
					format, err := strconv.Unquote(lit.Value)
					if err != nil || !secSQLKeyword.MatchString(format) {
						return true
					}
					sites++
					// Only %d (a placeholder number or a limit) and %s are used;
					// %s needs a reviewed reason.
					stringVerbs := strings.Count(strings.ReplaceAll(format, "%%", ""), "%s") +
						strings.Count(format, "%v") + strings.Count(format, "%q")
					if stringVerbs == 0 {
						checked++
						return true
					}
					if _, ok := secSQLConstantOnly[fn.Name.Name]; ok {
						constants[fn.Name.Name] = true
						checked++
						return true
					}
					covered := false
					for _, name := range secSQLAllowlists {
						if strings.Contains(bodyText, name+"[") || strings.Contains(bodyText, name+" ") {
							covered = true
						}
					}
					// Sites that join clauses built by the allowlisted loops
					// carry no caller text either.
					if !covered && strings.Contains(format, "SET %s") && strings.Contains(bodyText, "strings.Join(setClauses") {
						covered = true
					}
					if !covered && strings.Contains(format, "SET %s") && strings.Contains(bodyText, "strings.Join(stateSet") {
						covered = true
					}
					assert.True(t, covered, "%s: %s interpolates text into SQL without an allowlist (%q)",
						fset.Position(call.Pos()), fn.Name.Name, format)
					checked++
					return true
				})
			}
		}
		assert.Greater(t, sites, 30, "the scan must find the store's dynamic statements")
		assert.Equal(t, sites, checked)
		for name := range secSQLConstantOnly {
			assert.True(t, constants[name], "%s no longer builds SQL with a string verb: drop it from the reviewed list", name)
		}
	})

	t.Run("SEC-066 every public run status writer validates patch keys before the ledger update", func(t *testing.T) {
		src, err := os.ReadFile("runs.go")
		require.NoError(t, err)
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, "runs.go", src, 0)
		require.NoError(t, err)
		for _, name := range []string{"UpdateRunStatus", "UpdateRunStatusForActiveRun"} {
			found := false
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Name.Name != name || fn.Body == nil {
					continue
				}
				found = true
				body := string(src[fset.Position(fn.Body.Pos()).Offset:fset.Position(fn.Body.End()).Offset])
				assert.Contains(t, body, "validateRunStatusFields(fields)", "%s must validate patch keys", name)
			}
			assert.True(t, found, "%s not found", name)
		}
	})

	t.Run("SEC-066 the column allowlists hold no value a caller could choose freely", func(t *testing.T) {
		unsafe := regexp.MustCompile(`[^a-z0-9_]`)
		files, err := filepath.Glob("*.go")
		require.NoError(t, err)
		found := 0
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, 0)
			require.NoError(t, err)
			ast.Inspect(file, func(n ast.Node) bool {
				kv, ok := n.(*ast.AssignStmt)
				if !ok || len(kv.Lhs) != 1 || len(kv.Rhs) != 1 {
					return true
				}
				id, ok := kv.Lhs[0].(*ast.Ident)
				if !ok || (id.Name != "allowedColumns" && id.Name != "stateColumns") {
					return true
				}
				comp, ok := kv.Rhs[0].(*ast.CompositeLit)
				if !ok {
					return true
				}
				for _, el := range comp.Elts {
					entry, ok := el.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					if lit, ok := entry.Key.(*ast.BasicLit); ok {
						name, _ := strconv.Unquote(lit.Value)
						found++
						assert.False(t, unsafe.MatchString(name), "%s: column %q is not a plain lowercase identifier", fset.Position(lit.Pos()), name)
					}
				}
				return true
			})
		}
		assert.Greater(t, found, 20, "the scan must read the allowlists")
	})
}
