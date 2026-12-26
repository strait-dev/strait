package wftrace

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func lines(t *testing.T, r *Recorder) []string {
	t.Helper()
	got, err := r.Log().JSONLines()
	require.NoError(t, err)
	return strings.Split(strings.TrimSuffix(string(got), "\n"), "\n")
}

func TestRecorderWritesTheLinesOfConform(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-214 SPECS-033 a line holds the run, its journal and its waits by the names of the model", func(t *testing.T) {
		t.Parallel()
		r := New(Vars{}, Run("queued"), Step("1", "none"), Wait("w", "none"))
		require.NoError(t, r.Record("Claim", nil, Run("running"), Set("claim", 1)))
		require.NoError(t, r.Record("Save", []any{1}, Step("1", "completed")))
		require.NoError(t, r.Record("Open", []any{"w"}, Wait("w", "open")))
		want := []string{
			`{"state":{"journal":{"1":"none"},"run":"queued","wait":{"w":"none"}}}`,
			`{"action":"Claim","state":{"claim":1,"journal":{"1":"none"},"run":"running","wait":{"w":"none"}}}`,
			`{"action":"Save","params":[1],"state":{"claim":1,"journal":{"1":"completed"},"run":"running","wait":{"w":"none"}}}`,
			`{"action":"Open","params":["w"],"state":{"claim":1,"journal":{"1":"completed"},"run":"running","wait":{"w":"open"}}}`,
		}
		assert.Equal(t, want, lines(t, r))
	})

	t.Run("SPECS-033 a model with other names gets its own names", func(t *testing.T) {
		t.Parallel()
		r := New(Vars{Run: "pipeline", Journal: "steps", Waits: "waits"}, Run("running"), Step("a", 0), Wait("a", "open"))
		require.NoError(t, r.See(SetKey("kids", "a", 1)))
		assert.Equal(t, []string{
			`{"state":{"pipeline":"running","steps":{"a":0},"waits":{"a":"open"}}}`,
			`{"state":{"kids":{"a":1},"pipeline":"running","steps":{"a":0},"waits":{"a":"open"}}}`,
		}, lines(t, r))
	})

	t.Run("SPECS-033 a later change leaves the lines before it as they were", func(t *testing.T) {
		t.Parallel()
		r := New(Vars{}, Step("1", "none"), Step("2", "none"))
		require.NoError(t, r.Record("Save", nil, Step("1", "completed")))
		require.NoError(t, r.Record("Save", nil, Step("2", "completed")))
		got := lines(t, r)
		assert.Contains(t, got[0], `"journal":{"1":"none","2":"none"}`)
		assert.Contains(t, got[1], `"journal":{"1":"completed","2":"none"}`)
		assert.Contains(t, got[2], `"journal":{"1":"completed","2":"completed"}`)
	})

	t.Run("SPECS-033 a step without an action is refused and not recorded", func(t *testing.T) {
		t.Parallel()
		r := New(Vars{}, Run("queued"))
		require.Error(t, r.Record("", nil, Run("running")))
		assert.Equal(t, []string{`{"state":{"run":"queued"}}`}, lines(t, r))
	})

	t.Run("SPECS-033 the file holds the lines of the log", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "run.jsonl")
		r, err := Create(path, Vars{}, Run("queued"), Step("1", 0))
		require.NoError(t, err)
		require.NoError(t, r.Record("Claim", nil, Run("running")))
		require.NoError(t, r.Record("Save", []any{1}, Step("1", 1)))
		require.NoError(t, r.Close())
		body, err := os.ReadFile(path)
		require.NoError(t, err)
		want, err := r.Log().JSONLines()
		require.NoError(t, err)
		assert.Equal(t, string(want), string(body))
	})

	t.Run("SPECS-033 a file that exists is not written over", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "run.jsonl")
		require.NoError(t, os.WriteFile(path, []byte("{}\n"), 0o600))
		_, err := Create(path, Vars{}, Run("queued"))
		require.Error(t, err)
	})
}

func TestResumeGoesOnFromTheLastLine(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-214 SPECS-033 the lines of the file come back and new ones follow them", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "run.jsonl")
		first, err := Create(path, Vars{}, Run("queued"), Step("1", 0), Step("2", 0))
		require.NoError(t, err)
		require.NoError(t, first.Record("Claim", nil, Run("running"), Set("claim", 1)))
		require.NoError(t, first.Record("Save", []any{1}, Step("1", 1)))
		require.NoError(t, first.Close())

		next, err := Resume(path, Vars{})
		require.NoError(t, err)
		require.NoError(t, next.Record("Save", []any{1}, Step("2", 1)))
		require.NoError(t, next.Close())

		got := lines(t, next)
		require.Len(t, got, 4)
		assert.JSONEq(t, `{"action":"Save","params":[1],"state":{"claim":1,"journal":{"1":1,"2":1},"run":"running"}}`, got[3])
		body, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, strings.Join(got, "\n")+"\n", string(body))
	})

	t.Run("SPECS-033 a last line that a kill cut is dropped", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "run.jsonl")
		whole := `{"state":{"run":"queued"}}` + "\n"
		require.NoError(t, os.WriteFile(path, []byte(whole+`{"action":"Claim","sta`), 0o600))

		r, err := Resume(path, Vars{})
		require.NoError(t, err)
		require.NoError(t, r.Record("Claim", nil, Run("running")))
		require.NoError(t, r.Close())
		body, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, whole+`{"action":"Claim","state":{"run":"running"}}`+"\n", string(body))
	})

	t.Run("SPECS-033 a line that is not JSON is an error", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "run.jsonl")
		require.NoError(t, os.WriteFile(path, []byte("{\"state\":{}}\nnot json\n"), 0o600))
		_, err := Resume(path, Vars{})
		require.ErrorContains(t, err, "line 2")
	})
}
