package runstatelint

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTOOL212_MissedForms proves that a query that finds runs by state alone is a finding however
// its table, its column and its parts are written.
func TestTOOL212_MissedForms(t *testing.T) {
	t.Parallel()

	for name, code := range map[string]string{
		"a cast column":             "const q = `SELECT id FROM runs WHERE state::text = 'queued'`",
		"a condition in a constant": "func f() string {\n\tconst w = `state = 'queued'`\n\treturn `SELECT id FROM runs WHERE ` + w\n}",
		"a condition in a format":   "var q = fmt.Sprintf(`SELECT id FROM runs WHERE %s`, `state = 'queued'`)",
		"the id in one side of OR":  "const q = `SELECT id FROM runs WHERE state = 'queued' OR id = $1`",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Len(t, checkCode(t, code), 1)
		})
	}
}

// TestKindsOfRunsNamedWithSchema proves that a statement on runs is read when the table has its
// schema or quotes.
func TestKindsOfRunsNamedWithSchema(t *testing.T) {
	t.Parallel()

	for name, table := range map[string]string{"schema": "public.runs", "quotes": `"runs"`} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := writeTree(t, map[string]string{"internal/a/a.go": "package a\n\nconst q = `DELETE FROM " + table + " WHERE project_id = $1`\n"})
			problems, err := CheckKinds(root)
			require.NoError(t, err)
			assert.Len(t, problems, 1)
		})
	}
}

func TestTOOL292_PartsAndSidesThatAreServed(t *testing.T) {
	t.Parallel()

	for name, code := range map[string]string{
		"an index on both sides of OR":       "const q = `SELECT id FROM runs WHERE state = 'queued' AND index_state = 'active' OR id = $1`",
		"the id outside the OR":              "const q = `SELECT id FROM runs WHERE id = $1 AND (state = 'queued' OR state = 'running')`",
		"a side of OR that names no state":   "const q = `SELECT id FROM runs WHERE id = $1 AND state = 'queued' OR parent_run_id = $2`",
		"both columns in a constant":         "func f() string {\n\tconst w = `index_state = 'active' AND state = 'queued'`\n\treturn `SELECT id FROM runs WHERE ` + w\n}",
		"a name that is set twice":           "func f() string {\n\tw := `state = 'queued'`\n\tw = `id = $1`\n\treturn `SELECT id FROM runs WHERE ` + w\n}",
		"a parameter over a package name":    "const w = `state = 'queued'`\n\nfunc f(w string) string { return `SELECT id FROM runs WHERE ` + w }",
		"the same column name on a join":     "const q = `SELECT r.id FROM runs r JOIN steps s ON s.run_id = r.id OR s.other_id = r.id WHERE s.state::text = 'queued'`",
		"an argument that is another column": "var q = fmt.Sprintf(`SELECT id FROM runs WHERE id = %[2]s AND %[1]s`, `state = 'queued'`, `$1`)",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Empty(t, checkCode(t, code))
		})
	}

	t.Run("a local part that is a finding is reported once, or exempted where it is declared", func(t *testing.T) {
		t.Parallel()
		const code = "func f() string {\n\t%sconst w = `SELECT id FROM runs WHERE state = 'queued'`\n\treturn w + ` LIMIT 1`\n}"
		assert.Len(t, checkCode(t, fmt.Sprintf(code, "")), 1)
		assert.Empty(t, checkCode(t, fmt.Sprintf(code, "// state-ok: a test.\n\t")))
	})
}

// A state condition on one side of an OR, a cast kind and a kind in a format.
func TestTOOL292_MoreForms(t *testing.T) {
	t.Parallel()

	assert.Len(t, checkCode(t, "const q = `SELECT id FROM runs WHERE project_id = $1 AND (state = 'queued' OR id = $2)`"), 1)
	assert.Len(t, checkCode(t, "const q = `SELECT id FROM \"public\".\"runs\" WHERE \"state\" = 'queued'`"), 1)
	assert.Len(t, checkCode(t, "const q = `SELECT id FROM runs WHERE state::text = 'queued' AND index_state::text = 'active'`"), 1)

	root := writeTree(t, map[string]string{"internal/a/a.go": "package a\n\nimport \"fmt\"\n\nvar q = fmt.Sprintf(`DELETE FROM public.runs WHERE %s`, `kind::text = 'job'`)\n"})
	problems, err := CheckKinds(root)
	require.NoError(t, err)
	assert.Empty(t, problems)
}
