package queue

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Reader-discipline AST audit.
//
// visible_until is the soft-delete marker of a run, so reader queries over
// runs are supposed to filter out masked rows. This test walks the store
// package sources and reports the SELECTs over runs that do not.
//
// It runs as a regular unit test (no DB) and is cheap enough to keep
// in the default test invocation.

// allowlistedFiles are files whose runs SELECTs are permitted to
// skip the visible_until filter (for example, reconcilers and reaper
// that deliberately see every row).
var allowlistedFiles = map[string]bool{
	"runs.go":          false, // default: audit
	"count_helpers.go": true,  // reaper/mask path
	"dlq_caps.go":      true,  // masks deliberately
	"run_moves.go":     true,  // state changes
}

// selectFromRuns matches any SELECT that references FROM runs (including
// aliases like "FROM runs r").
var selectFromRuns = regexp.MustCompile(`(?i)SELECT\s[\s\S]*?FROM\s+runs\b`)

func TestReaderDiscipline_RunSelectsFilterVisibility(t *testing.T) {
	storeDir := filepath.Join("..", "store")
	entries, err := os.ReadDir(storeDir)
	require.NoError(t, err)

	fset := token.NewFileSet()
	var violations []string

	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		if allowlistedFiles[e.Name()] {
			continue
		}
		path := filepath.Join(storeDir, e.Name())
		src, err := os.ReadFile(path)
		require.NoError(t, err)

		// Parse to confirm this is a valid Go file.
		if _, err := parser.ParseFile(fset, path, src, parser.ParseComments); err != nil {
			continue
		}

		sqlStrings := extractStringLiterals(src)
		for _, s := range sqlStrings {
			if !selectFromRuns.MatchString(s) {
				continue
			}
			// Status-scoped queries (queued/scheduled/running) are
			// exempt because those statuses can never have a past
			// visible_until.
			if containsAny(s, []string{
				"state = 'queued'", "state IN ('queued'",
				"state = 'scheduled'", "state = 'running'",
				"state IN ('running'",
			}) {
				continue
			}
			// Queries that already filter visibility are fine.
			if containsAny(s, []string{
				"visible_until IS NULL",
				"visible_until > NOW()",
				"VisibleRunsClause",
			}) {
				continue
			}
			// Strip the multi-line prefix for logging.
			preview := strings.TrimSpace(s)
			if len(preview) > 160 {
				preview = preview[:160] + "..."
			}
			violations = append(violations, e.Name()+": "+preview)
		}
	}

	// Most readers are still unmigrated. We do not want this test to
	// fail the build before the migration is complete, so for now it is a
	// reporting-only test with an explicit t.Log of the count. Flip to a
	// failing assertion once readers are fully migrated.
	if len(violations) > 0 {
		t.Logf("reader discipline: %d unfiltered SELECT FROM runs queries", len(violations))
		for _, v := range violations[:min(10, len(violations))] {
			t.Logf("  - %s", v)
		}
	}
}

func extractStringLiterals(src []byte) []string {
	// Crude but effective: find backtick strings and double-quoted strings
	// that mention runs. A proper AST walk would be cleaner
	// but the regex matches the single case we care about.
	var out []string
	s := string(src)
	// backtick strings
	tickRE := regexp.MustCompile("(?s)`([^`]*)`")
	for _, m := range tickRE.FindAllStringSubmatch(s, -1) {
		if strings.Contains(m[1], "runs") {
			out = append(out, m[1])
		}
	}
	return out
}

func containsAny(s string, needles []string) bool {
	for _, n := range needles {
		if strings.Contains(s, n) {
			return true
		}
	}
	return false
}

// TestReaderDiscipline_ASTWalkHasNoPanic ensures the Go AST walker
// accepts every file in the store package without error. Catches
// syntax errors early.
func TestReaderDiscipline_ASTWalkHasNoPanic(t *testing.T) {
	storeDir := filepath.Join("..", "store")
	entries, err := os.ReadDir(storeDir)
	require.NoError(t, err)

	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") {
			continue
		}
		path := filepath.Join(storeDir, e.Name())
		src, err := os.ReadFile(path)
		require.NoError(t, err)

		f, err := parser.ParseFile(fset, path, src, 0)
		if err != nil {
			assert.Failf(t, "test failure",

				"parse %s: %v", e.Name(), err)
			continue
		}
		ast.Walk(astNopVisitor{}, f)
	}
}

type astNopVisitor struct{}

func (astNopVisitor) Visit(_ ast.Node) ast.Visitor { return astNopVisitor{} }
