package depguardcheck

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startingEdges is the allow-list as it was first written. It never grows, so a
// line that is not in it cannot be added to the allow-list.
func startingEdges(t *testing.T) map[string]bool {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "allowlist.start"))
	require.NoError(t, err)
	out := map[string]bool{}
	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		out[line] = true
	}
	return out
}

// grown returns the edges that are not in the previous version of the list.
func grown(edges []Edge, previous map[string]bool) []string {
	var out []string
	for _, e := range edges {
		if !previous[e.Key()] {
			out = append(out, e.Key())
		}
	}
	return out
}

func TestAllowList(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-034 the tree breaks no rule beyond the allow-list and no entry is stale", func(t *testing.T) {
		t.Parallel()

		findings, err := Check(moduleRoot(), Units(), realAllowList(t))
		require.NoError(t, err)
		assert.Empty(t, findings)
	})

	t.Run("TOOL-034 every entry names a phase, an owner and a ruled directory", func(t *testing.T) {
		t.Parallel()

		dirs := map[string]bool{}
		for _, u := range Units() {
			dirs[u.Dir] = true
		}
		for _, e := range realAllowList(t) {
			assert.NotEmpty(t, e.Phase, e.Key())
			assert.NotEmpty(t, e.Owner, e.Key())
			assert.True(t, dirs[e.Dir], "%s is not a ruled directory", e.Dir)
		}
	})

	t.Run("TOOL-034 the list only shrinks", func(t *testing.T) {
		t.Parallel()

		assert.Empty(t, grown(realAllowList(t), startingEdges(t)), "new imports break the allowed edges; change the table instead")
	})

	t.Run("TOOL-034 an added line is detected", func(t *testing.T) {
		t.Parallel()

		added := Edge{Dir: "internal/runs", Import: "strait/internal/triggers", Phase: "P3", Owner: "runs"}
		edges := append(realAllowList(t), added)
		assert.Equal(t, []string{added.Key()}, grown(edges, startingEdges(t)))
	})

	t.Run("TOOL-034 a new edge outside the list fails", func(t *testing.T) {
		t.Parallel()

		file := "internal/worker/a.go"
		edge := Edge{Dir: "internal/worker", Import: "strait/internal/queue", Phase: "P3", Owner: "runs"}
		findings := checkTree(t, map[string]string{file: goSource(file, "strait/internal/queue", "strait/internal/pipelines")}, edge)
		requireFinding(t, findings, file, "worker", "strait/internal/pipelines")
		assert.Len(t, findings, 1)
	})

	t.Run("TOOL-034 an entry whose import is gone fails", func(t *testing.T) {
		t.Parallel()

		edge := Edge{Dir: "internal/worker", Import: "strait/internal/queue", Phase: "P3", Owner: "runs", Line: 7}
		findings := checkTree(t, map[string]string{"internal/worker/a.go": goSource("internal/worker/a.go")}, edge)
		requireFinding(t, findings, AllowListFile, staleRule, "remove it")
	})

	t.Run("TOOL-034 an entry the rules already allow fails", func(t *testing.T) {
		t.Parallel()

		file := "internal/worker/a.go"
		edge := Edge{Dir: "internal/worker", Import: "strait/internal/domain", Phase: "P3", Owner: "runs"}
		findings := checkTree(t, map[string]string{file: goSource(file, "strait/internal/domain")}, edge)
		requireFinding(t, findings, AllowListFile, staleRule, "remove it")
	})

	t.Run("TOOL-034 a malformed line, an unknown phase and a repeat are rejected", func(t *testing.T) {
		t.Parallel()

		for _, input := range []string{
			"internal/worker strait/internal/queue P3",
			"internal/worker strait/internal/queue P99 runs",
			"internal/worker strait/internal/queue P3 runs\ninternal/worker strait/internal/queue P4 workers",
		} {
			_, err := ParseAllowList(strings.NewReader(input))
			assert.Error(t, err, input)
		}
	})
}
