package runstatelint

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func checkKindsTree(t *testing.T, files map[string]string) []Problem {
	t.Helper()
	root := writeTree(t, files)
	problems, err := CheckKinds(root)
	require.NoError(t, err)
	return problems
}

// checkKindsCode checks one file whose third line is the first of code.
func checkKindsCode(t *testing.T, code string) []Problem {
	t.Helper()
	return checkKindsTree(t, map[string]string{"internal/a/a.go": "package a\n\n" + code + "\n"})
}

func TestTOOL213_StatementsThatSayNoKind(t *testing.T) {
	t.Parallel()

	for name, sql := range map[string]string{
		"TOOL-213 a read by project":            "SELECT id FROM runs WHERE project_id = $1",
		"TOOL-213 a read by id":                 "SELECT state FROM runs WHERE id = $1",
		"TOOL-213 a sweep":                      "SELECT id FROM runs WHERE state = 'queued' AND index_state = 'active' AND expires_at <= now()",
		"TOOL-213 an update":                    "UPDATE runs r SET priority = 1 WHERE r.id = $1",
		"TOOL-213 a delete":                     "DELETE FROM runs WHERE id = ANY($1)",
		"TOOL-213 an insert without the column": "INSERT INTO runs (id, project_id) VALUES ($1, $2)",
		"TOOL-213 an aliased insert without it": "INSERT INTO runs AS r (id, project_id) VALUES ($1, $2)",
		"TOOL-213 a join":                       "SELECT a.id FROM run_attempts a JOIN runs r ON r.id = a.run_id",
		"TOOL-213 one of two queries":           "SELECT id FROM runs WHERE kind = 'job' UNION ALL SELECT id FROM runs WHERE state = 'queued'",
		"TOOL-213 a query inside another":       "SELECT j.id, (SELECT count(*) FROM runs r WHERE r.definition_id = j.id) FROM jobs j",
		"TOOL-213 the kind of another table":    "SELECT r.id FROM runs r JOIN timers t ON t.subject_id = r.id::text WHERE t.kind = 'sleep'",
		"TOOL-213 a kind that is only selected": "SELECT id, kind FROM runs WHERE id = $1",
		"TOOL-213 a kind only in a comment":     "SELECT id FROM runs WHERE id = $1 -- kind = 'job'",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			want := []Problem{{File: "internal/a/a.go", Line: 3, Message: missingKinds, In: "q"}}
			assert.Equal(t, want, checkKindsCode(t, "const q = `"+sql+"`"))
		})
	}
}

func TestTOOL213_StatementsThatPass(t *testing.T) {
	t.Parallel()

	for name, sql := range map[string]string{
		"TOOL-213 one kind":                    "SELECT id FROM runs WHERE kind = 'job' AND state = 'queued'",
		"TOOL-213 a kind given by the caller":  "SELECT id FROM runs r WHERE r.project_id = $1 AND r.kind = ANY($2)",
		"TOOL-213 a list of kinds":             "SELECT id FROM runs WHERE kind IN ('job', 'agent')",
		"TOOL-213 every kind but one":          "SELECT id FROM runs r WHERE r.kind <> 'pipeline'",
		"TOOL-213 the kind in the join":        "SELECT s.run_id FROM run_slots s JOIN runs r ON r.id = s.run_id AND r.kind = 'job'",
		"TOOL-213 an insert with the column":   "INSERT INTO runs (id, kind) VALUES ($1, 'pipeline')",
		"TOOL-213 an aliased insert with it":   "INSERT INTO runs AS r (id, kind) VALUES ($1, 'pipeline')",
		"TOOL-213 another table":               "SELECT id FROM pipeline_step_runs WHERE id = $1",
		"TOOL-213 a table that starts as runs": "SELECT id FROM runs_archive",
		"TOOL-213 an error text":               "delete from runs: the project is gone",
		"TOOL-213 prose":                       "Sends a streaming chunk for real-time output from runs.",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Empty(t, checkKindsCode(t, "const q = `"+sql+"`"))
		})
	}
}

func TestTOOL213_Comments(t *testing.T) {
	t.Parallel()

	const query = "const q = `SELECT state FROM runs WHERE id = $1`"
	for _, comment := range []string{
		"// run-kinds: job. The id comes from a claim, and only jobs are claimed.",
		"// run-kinds: job, agent. Both are called.",
		"// run-kinds: all. The state of any run may be read.",
		"// GetState reads a state.\n//\n// run-kinds: all. The state of any run may be read.",
	} {
		assert.Empty(t, checkKindsCode(t, comment+"\n"+query), comment)
	}
	for _, comment := range []string{
		"// run-kinds:",
		"// run-kinds: job",
		"// run-kinds: job.",
		"// run-kinds: jobs. A word that is no kind.",
		"// run-kinds: job, all. All is every kind already.",
	} {
		problems := checkKindsCode(t, comment+"\n"+query)
		require.Len(t, problems, 1, comment)
		assert.Equal(t, 3, problems[0].Line, comment)
		assert.Contains(t, problems[0].Message, badKinds, comment)
	}

	unused := checkKindsCode(t, "// run-kinds: job. The statement says it itself.\nconst q = `SELECT id FROM runs WHERE kind = 'job'`")
	assert.Equal(t, []Problem{{File: "internal/a/a.go", Line: 3, Message: unusedKinds}}, unused)
}

// The kind can be in a part that has a name of its own, also in another package.
func TestTOOL213_StatementsBuiltFromParts(t *testing.T) {
	t.Parallel()

	assert.Empty(t, checkKindsTree(t, map[string]string{
		"internal/a/a.go": "package a\n\nvar q = `SELECT id FROM runs r WHERE r.id = $1 AND ` + b.Jobs\n",
		"internal/b/b.go": "package b\n\nconst Jobs = `r.kind = 'job'`\n",
	}))
}

func TestTOOL213_AllowList(t *testing.T) {
	t.Parallel()

	const file = "internal/a/a.go"
	code := "package a\n\nfunc read() []string {\n\treturn []string{\n\t\t`SELECT state FROM runs WHERE id = $1`,\n\t\t`DELETE FROM runs WHERE id = $1`,\n\t}\n}\n"
	check := func(t *testing.T, list string) []Problem {
		t.Helper()
		problems, err := CheckKindsTree(writeTree(t, map[string]string{file: code, KindsAllowFile: list}))
		require.NoError(t, err)
		return problems
	}

	t.Run("TOOL-213 an entry covers the open statements of its name", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, check(t, "# a comment\n\n"+file+" read 2 P5-10\n"))
	})
	t.Run("TOOL-213 one statement more than its entry allows is a finding", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, []Problem{
			{File: file, Line: 5, Message: missingKinds, In: "read"},
			{File: file, Line: 6, Message: missingKinds, In: "read"},
		}, check(t, file+" read 1 P5-10\n"))
	})
	t.Run("TOOL-213 an entry of another name covers nothing and is stale", func(t *testing.T) {
		t.Parallel()
		problems := check(t, file+" read 2 P5-10\n"+file+" write 1 P5-10\n")
		require.Len(t, problems, 1)
		assert.Equal(t, KindsAllowFile, problems[0].File)
		assert.Equal(t, 2, problems[0].Line)
		assert.Contains(t, problems[0].Message, "lower or remove it")
	})
	t.Run("TOOL-213 an entry that allows too many is stale", func(t *testing.T) {
		t.Parallel()
		problems := check(t, file+" read 3 P5-10\n")
		require.Len(t, problems, 1)
		assert.Contains(t, problems[0].Message, "has 2 open statement(s) and the entry allows 3")
	})
	t.Run("TOOL-213 a malformed line, a count of zero and a repeat are rejected", func(t *testing.T) {
		t.Parallel()
		for _, list := range []string{"a.go read 1", "a.go read 0 P5-10", "a.go read x P5-10", "a.go read 1 P5-10\na.go read 2 P5-10"} {
			_, err := ParseKindsAllowList(strings.NewReader(list))
			assert.Error(t, err, list)
		}
	})
}

// TOOL-213: every statement of the server on runs says which run kinds it covers, or is on the list
// of those that are not decided.
func TestRepositoryStatementsSayTheirRunKinds(t *testing.T) {
	t.Parallel()

	problems, err := CheckKindsTree(filepath.Join("..", ".."))
	require.NoError(t, err)
	assert.Empty(t, problems)
}

// TOOL-213: the list only shrinks. testdata/kinds.start is the list as it was first written.
func TestRunKindsAllowListOnlyShrinks(t *testing.T) {
	t.Parallel()

	start, err := readKindsAllowList(filepath.Join("testdata", "kinds.start"))
	require.NoError(t, err)
	now, err := readKindsAllowList("kinds_allowlist.txt")
	require.NoError(t, err)
	most := map[holder]int{}
	for _, e := range start {
		most[holder{e.File, e.In}] = e.Count
	}
	for _, e := range now {
		assert.LessOrEqual(t, e.Count, most[holder{e.File, e.In}], "%s of %s: say the kinds at the statement, not here", e.In, e.File)
	}
}
