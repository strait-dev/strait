package skiplocklint

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, content := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o600))
	}
	return root
}

func scanTree(t *testing.T, files map[string]string) []Use {
	t.Helper()
	uses, err := Scan(writeTree(t, files))
	require.NoError(t, err)
	return uses
}

func TestScanFindsEveryForm(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		file string
		body string
		want []Use
	}{
		{
			name: "a raw Go string, on the line of the clause",
			file: "internal/a/q.go",
			body: "package a\n\nconst q = `\n\tSELECT id FROM t\n\tFOR UPDATE SKIP LOCKED`\n",
			want: []Use{{File: "internal/a/q.go", Line: 5}},
		},
		{
			name: "lower case split over two lines",
			file: "internal/a/q.go",
			body: "package a\n\nconst q = `select 1 for update skip\n\tlocked`\n",
			want: []Use{{File: "internal/a/q.go", Line: 3}},
		},
		{
			name: "literals joined with a plus",
			file: "internal/a/q.go",
			body: "package a\n\nconst q = \"SELECT 1 FOR UPDATE SKIP \" + \"LOCKED\"\n",
			want: []Use{{File: "internal/a/q.go", Line: 3}},
		},
		{
			name: "a literal inside a joined call",
			file: "internal/a/q.go",
			body: "package a\n\nimport \"fmt\"\n\nvar q = \"SELECT 1 \" + fmt.Sprint(\"FOR UPDATE SKIP LOCKED\")\n",
			want: []Use{{File: "internal/a/q.go", Line: 5}},
		},
		{
			name: "a SQL file, once per use",
			file: "migrations/000011_x.up.sql",
			body: "SELECT 1 FOR UPDATE SKIP LOCKED;\nSELECT 2 FOR SHARE Skip Locked;\n",
			want: []Use{{File: "migrations/000011_x.up.sql", Line: 1}, {File: "migrations/000011_x.up.sql", Line: 2}},
		},
		{
			name: "a function body in a SQL file, with a comment between the words",
			file: "migrations/000011_x.up.sql",
			body: "CREATE FUNCTION f() RETURNS void AS $$\nBEGIN\n  PERFORM 1 FOR UPDATE SKIP /* why */ LOCKED;\nEND $$ LANGUAGE plpgsql;\n",
			want: []Use{{File: "migrations/000011_x.up.sql", Line: 3}},
		},
		{
			name: "dynamic SQL in quotes still counts",
			file: "migrations/000011_x.up.sql",
			body: "EXECUTE '-- x' || ' FOR UPDATE SKIP LOCKED';\n",
			want: []Use{{File: "migrations/000011_x.up.sql", Line: 1}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, scanTree(t, map[string]string{tc.file: tc.body}))
		})
	}
}

func TestScanIgnores(t *testing.T) {
	t.Parallel()

	const clause = "FOR UPDATE SKIP LOCKED"
	assert.Empty(t, scanTree(t, map[string]string{
		"internal/a/comment.go":                     "package a\n\n// " + clause + "\n",
		"internal/a/sqlcomment.go":                  "package a\n\nconst q = `SELECT 1 -- " + clause + "\n/* " + clause + " */`\n",
		"internal/a/q_test.go":                      "package a\n\nconst q = \"" + clause + "\"\n",
		"internal/a/testdata/q.sql":                 clause + ";",
		"migrations/000011_x.up.sql":                "-- " + clause + "\n/* /* nested */ " + clause + " */\nSELECT 1;",
		"migrations/v1/000001_old.up.sql":           clause + ";",
		"migrations/000001_extensions_pgque.up.sql": clause + ";",
		"docs/notes.md":                             clause,
	}))
}

func TestCheckFailsOnAFixture(t *testing.T) {
	t.Parallel()

	files := map[string]string{
		"internal/a/queue.go": "package a\n\nconst q = `SELECT 1 FOR UPDATE SKIP LOCKED`\n",
		AllowListFile:         "# empty\n",
	}
	problems, err := CheckTree(writeTree(t, files))
	require.NoError(t, err)
	require.Len(t, problems, 1)
	assert.Equal(t, "internal/a/queue.go", problems[0].File)
	assert.Equal(t, 3, problems[0].Line)
	assert.Contains(t, problems[0].String(), "internal/a/queue.go:3 ")
	assert.Contains(t, problems[0].Message, "1 in this file, 0 allowed")
}

func TestCheckHoldsEachFileToItsEntry(t *testing.T) {
	t.Parallel()

	uses := []Use{{File: "a.go", Line: 3}, {File: "a.go", Line: 9}}

	t.Run("the allowed number passes", func(t *testing.T) {
		t.Parallel()

		assert.Empty(t, Check(uses, []Entry{{File: "a.go", Count: 2}}))
	})
	t.Run("one more use fails", func(t *testing.T) {
		t.Parallel()

		assert.Len(t, Check(uses, []Entry{{File: "a.go", Count: 1}}), 2)
	})
	t.Run("a removed use forces the entry down", func(t *testing.T) {
		t.Parallel()

		problems := Check(uses, []Entry{{File: "a.go", Count: 3, Line: 4}})
		require.Len(t, problems, 1)
		assert.Equal(t, AllowListFile, problems[0].File)
		assert.Equal(t, 4, problems[0].Line)
	})
	t.Run("an entry for a file that is gone fails", func(t *testing.T) {
		t.Parallel()

		assert.Len(t, Check(nil, []Entry{{File: "gone.go", Count: 1}}), 1)
	})
}

func TestParseAllowListRejects(t *testing.T) {
	t.Parallel()

	for _, input := range []string{
		"a.go 1",
		"a.go none P4",
		"a.go 0 P4",
		"a.go 1 P4\na.go 2 P5",
	} {
		_, err := ParseAllowList(strings.NewReader(input))
		assert.Error(t, err, input)
	}
}

func TestRepositoryUsesOnlyTheAllowList(t *testing.T) {
	t.Parallel()

	problems, err := CheckTree(filepath.Join("..", ".."))
	require.NoError(t, err)
	assert.Empty(t, problems)
}

// ceilings is the number of uses each owner may still hold. It only goes down:
// raising a number or adding an owner needs a change to the queue rule itself.
var ceilings = map[string]int{
	"P3-13": 19,
	"P3-22": 1,
	"P4":    3,
	"P5":    3,
	"P6":    2,
	"G":     1,
}

func TestAllowListOnlyShrinks(t *testing.T) {
	t.Parallel()

	f, err := os.Open("allowlist.txt")
	require.NoError(t, err)
	defer f.Close()
	entries, err := ParseAllowList(f)
	require.NoError(t, err)

	totals := map[string]int{}
	for _, e := range entries {
		totals[e.Owner] += e.Count
	}
	for owner, total := range totals {
		ceiling, known := ceilings[owner]
		assert.True(t, known, "unknown owner %q", owner)
		assert.LessOrEqual(t, total, ceiling, "%s allows more uses than before", owner)
	}
}
