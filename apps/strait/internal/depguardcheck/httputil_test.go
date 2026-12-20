package depguardcheck

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSSRFClientIsLimited(t *testing.T) {
	t.Parallel()

	const guarded = "strait/internal/httputil"

	t.Run("TOOL-031 runs and rest may not import the SSRF client", func(t *testing.T) {
		t.Parallel()

		files := map[string]string{
			"internal/runs/a.go": goSource("internal/runs/a.go", guarded),
			"internal/rest/a.go": goSource("internal/rest/a.go", guarded),
		}
		findings := checkTree(t, files)
		requireFinding(t, findings, "internal/runs/a.go", "runs", guarded)
		requireFinding(t, findings, "internal/rest/a.go", "rest", guarded)

		out, clean := lint(t, writeTree(t, files), "depguard")
		require.False(t, clean, out)
		requireLintFinding(t, out, "internal/runs/a.go", "runs", guarded)
		// The allow-list still grants rest this import, so the linter's real config lets it pass.
	})

	t.Run("TOOL-031 dispatch and the sinks may", func(t *testing.T) {
		t.Parallel()

		files := map[string]string{}
		for _, dir := range []string{"dispatch", "events", "clickhouse", "logdrain", "notification", "webhook"} {
			file := "internal/" + dir + "/a.go"
			files[file] = goSource(file, guarded)
		}
		assert.Empty(t, checkTree(t, files))
		out, clean := lint(t, writeTree(t, files), "depguard")
		assert.True(t, clean, out)
	})

	t.Run("TOOL-031 only dispatch and the sinks are allowed by rule", func(t *testing.T) {
		t.Parallel()

		var users []string
		for _, u := range Units() {
			if u.Name != "httputil" && u.Permits(guarded) {
				users = append(users, u.Name)
			}
		}
		assert.Equal(t, []string{"clickhouse", "dispatch", "events", "logdrain", "notification", "webhook"}, users)
	})
}
