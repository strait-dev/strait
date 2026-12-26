package runstatelint

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeTree writes files under a new root that has every scanned directory.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for _, dir := range scannedDirs {
		require.NoError(t, os.MkdirAll(filepath.Join(root, dir), 0o755))
	}
	for rel, content := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o600))
	}
	return root
}

func checkTree(t *testing.T, files map[string]string) []Problem {
	t.Helper()
	problems, err := Check(writeTree(t, files))
	require.NoError(t, err)
	return problems
}

// checkCode checks one file whose third line is the first of code.
func checkCode(t *testing.T, code string) []Problem {
	t.Helper()
	return checkTree(t, map[string]string{"internal/a/a.go": "package a\n\n" + code + "\n"})
}

func TestTOOL212_QueriesThatFindRunsByStateAlone(t *testing.T) {
	t.Parallel()

	for name, sql := range map[string]string{
		"TOOL-212 an equality":                        "SELECT id FROM runs WHERE state = 'queued'",
		"TOOL-212 a list of states":                   "SELECT count(*) FROM runs r WHERE r.project_id = $1 AND r.state IN ('queued', 'running')",
		"TOOL-212 an array of states":                 "SELECT id FROM runs WHERE state = ANY($1)",
		"TOOL-212 the state on the right":             "SELECT id FROM runs r JOIN input i ON true WHERE i.from_state = r.state",
		"TOOL-212 an update":                          "UPDATE runs SET state = 'queued' WHERE state = 'scheduled' AND scheduled_at <= now()",
		"TOOL-212 a delete":                           "DELETE FROM runs WHERE state = 'completed' AND finished_at < $1",
		"TOOL-212 a condition in parentheses":         "SELECT id FROM runs WHERE project_id = $1 AND (state = 'queued' OR priority > 3)",
		"TOOL-212 a query inside another":             "SELECT j.id, (SELECT count(*) FROM runs r WHERE r.state = 'queued' AND r.definition_id = j.id) FROM jobs j WHERE j.id = $1",
		"TOOL-212 a common table expression":          "WITH due AS (SELECT id FROM runs WHERE state = 'queued') UPDATE runs r SET priority = 1 FROM due d WHERE r.id = d.id",
		"TOOL-212 index_state in the next query only": "SELECT id FROM runs WHERE state = 'queued' UNION ALL SELECT id FROM runs WHERE state = 'waiting' AND index_state = 'waiting'",
		"TOOL-212 another table joined by the run id": "SELECT r.id FROM runs r JOIN run_attempts a ON a.run_id = r.id WHERE r.state = 'running'",
		"TOOL-212 a condition on its own":             "r.state = 'queued' AND r.visible_until IS NULL",
		"TOOL-212 index_state only in a comment":      "SELECT id FROM runs WHERE state = 'queued' -- index_state = 'active'",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			want := []Problem{{File: "internal/a/a.go", Line: 3, Message: missingIndexState}}
			assert.Equal(t, want, checkCode(t, "const q = `"+sql+"`"))
		})
	}
}

func TestTOOL212_QueriesThatPass(t *testing.T) {
	t.Parallel()

	for name, sql := range map[string]string{
		"TOOL-212 both columns":                        "SELECT id FROM runs WHERE state = 'queued' AND index_state = 'active'",
		"TOOL-212 a run found by its id":               "SELECT id FROM runs r WHERE r.id = $1 AND r.state = 'queued'",
		"TOOL-212 runs found by the ids of another":    "UPDATE runs r SET priority = 1 FROM picked p WHERE r.id = p.id AND r.state = 'queued'",
		"TOOL-212 runs joined by their id":             "SELECT s.run_id FROM run_slots s JOIN runs r ON r.id = s.run_id AND r.state = 'running'",
		"TOOL-212 a condition no index can answer":     "SELECT id FROM runs r WHERE (r.state = 'queued') IS TRUE",
		"TOOL-212 a state that is only read or set":    "UPDATE runs SET state = 'queued' WHERE parent_run_id = $1 RETURNING state = 'queued'",
		"TOOL-212 a filter on an aggregate":            "SELECT count(*) FILTER (WHERE state = 'queued') FROM runs WHERE project_id = $1",
		"TOOL-212 a state the query leaves out":        "SELECT id FROM runs WHERE project_id = $1 AND state <> 'queued' AND state NOT IN ('running')",
		"TOOL-212 the state of another table":          "SELECT r.id FROM runs r JOIN timers t ON t.run_id = r.id WHERE t.state = 'due'",
		"TOOL-212 a table whose name starts with runs": "SELECT id FROM runs_archive WHERE state = 'queued'",
		"TOOL-212 a SET list on its own":               "state = 'canceled', finished_at = $1",
		"TOOL-212 prose":                               "the state of the run is = unknown",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Empty(t, checkCode(t, "const q = `"+sql+"`"))
		})
	}
}

func TestTOOL212_StatementsBuiltFromParts(t *testing.T) {
	t.Parallel()

	const finds = "func f() string { return `SELECT id FROM runs r WHERE ` + "
	t.Run("TOOL-212 a part named in the package or in another one is read", func(t *testing.T) {
		t.Parallel()
		problems := checkTree(t, map[string]string{
			"internal/a/a.go": "package a\n\n" + finds + "filter }\n",
			"internal/a/b.go": "package a\n\nconst filter = `state = ` + queued\n\nconst queued = `'queued'`\n",
			"internal/c/c.go": "package c\n\n" + finds + "b.Both }\n",
			"internal/b/b.go": "package b\n\nconst Both = `r.state = 'queued' AND r.index_state = 'active'`\n",
		})
		assert.Equal(t, []Problem{{File: "internal/a/a.go", Line: 3, Message: missingIndexState}}, problems)
	})

	t.Run("TOOL-212 a part the program computes hides nothing beside it", func(t *testing.T) {
		t.Parallel()
		assert.Len(t, checkCode(t, finds+"g() + ` AND r.state = 'queued'` }"), 1)
		assert.Len(t, checkCode(t, "var q = `WITH picked AS (` + g(`SELECT id FROM runs WHERE state = 'queued'`) + `)`"), 1)
	})

	t.Run("TOOL-212 names that refer to each other end", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, checkCode(t, "const a = `x state ` + b\n\nconst b = `y` + a"))
	})
}

func TestTOOL212_Exemptions(t *testing.T) {
	t.Parallel()

	const query = "`SELECT id FROM runs WHERE parent_run_id = $1 AND state = 'queued'`"
	t.Run("TOOL-212 a comment with a reason above the statement or above the text exempts it", func(t *testing.T) {
		t.Parallel()
		for _, code := range []string{
			"// state-ok: the parent index finds them.\nconst q = " + query,
			"// Children lists them.\n//\n// state-ok: the parent index\n// finds them.\nconst q = " + query,
			"func f() {\n\t// state-ok: the parent index finds them.\n\tg(1, " + query + ")\n}",
			"var q = g(\n\t1,\n\t// state-ok: the parent index finds them.\n\t" + query + ",\n)",
		} {
			assert.Empty(t, checkCode(t, code), code)
		}
	})

	t.Run("TOOL-212 a comment on the function or on another statement exempts nothing", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, []Problem{
			{File: "internal/a/a.go", Line: 3, Message: unusedMark},
			{File: "internal/a/a.go", Line: 5, Message: missingIndexState},
		}, checkCode(t, "// state-ok: the parent index finds them.\nfunc f() {\n\tg("+query+")\n}"))
	})

	t.Run("TOOL-212 a comment with no reason is a finding", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, []Problem{{File: "internal/a/a.go", Line: 3, Message: missingReason}},
			checkCode(t, "// state-ok:\nconst q = "+query))
	})

	t.Run("TOOL-212 a comment that is no longer needed is a finding", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, []Problem{{File: "internal/a/a.go", Line: 3, Message: unusedMark}},
			checkCode(t, "// state-ok: nothing filters on state.\nconst q = `SELECT id FROM runs`"))
	})
}

func TestTOOL212_Files(t *testing.T) {
	t.Parallel()

	const query = "package a\n\nconst q = `SELECT id FROM runs WHERE state = 'queued'`\n"
	t.Run("TOOL-212 tests and test tools are not read, files behind a build tag are", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, []Problem{{File: "cmd/strait/a.go", Line: 5, Message: missingIndexState}}, checkTree(t, map[string]string{
			"cmd/strait/a.go":          "//go:build windows\n\n" + query,
			"internal/a/a_test.go":     query,
			"internal/a/testdata/a.go": query,
			"internal/crash/a.go":      query,
			"internal/loadtest/a/a.go": query,
			"internal/testutil/a.go":   query,
			"test/loadtest/a.go":       query,
		}))
	})

	t.Run("TOOL-212 a finding names its file and line and what to do", func(t *testing.T) {
		t.Parallel()
		message := checkCode(t, "const q = `SELECT id FROM runs WHERE state = 'queued'`")[0].String()
		assert.Contains(t, message, "internal/a/a.go:3 ")
		assert.Contains(t, message, "index_state")
		assert.Contains(t, message, "// state-ok: <reason>")
	})

	t.Run("TOOL-212 a file that does not parse is an error", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(root, "cmd"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "internal"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, "internal", "a.go"), []byte("package"), 0o600))
		_, err := Check(root)
		require.ErrorContains(t, err, "internal/a.go")
	})
}

// TOOL-212: every query of the server that finds runs by state uses an index, or says above it
// which other index finds them.
func TestRepositoryFindsRunsByIndexState(t *testing.T) {
	t.Parallel()

	problems, err := Check(filepath.Join("..", ".."))
	require.NoError(t, err)
	assert.Empty(t, problems)
}
