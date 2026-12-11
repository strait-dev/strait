package depguardcheck

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommandHoldsWiringOnly(t *testing.T) {
	t.Parallel()

	const pgxpool = "github.com/jackc/pgx/v5/pgxpool"
	file := "cmd/strait/usage.go"
	outside := map[string]string{file: goSource(file, "strait/internal/store", pgxpool)}

	t.Run("TOOL-032 the store and the driver outside the wiring files are flagged", func(t *testing.T) {
		t.Parallel()

		findings := checkTree(t, outside)
		requireFinding(t, findings, file, sqlRule, "strait/internal/store")
		requireFinding(t, findings, file, sqlRule, pgxpool)

		out, clean := lint(t, writeTree(t, outside), "depguard")
		require.False(t, clean, out)
		requireLintFinding(t, out, file, sqlRule, "strait/internal/store")
		requireLintFinding(t, out, file, sqlRule, pgxpool)
	})

	t.Run("TOOL-032 a wiring file may connect the store", func(t *testing.T) {
		t.Parallel()

		wiring := "cmd/strait/services.go"
		files := map[string]string{wiring: goSource(wiring, "strait/internal/store", pgxpool, "strait/internal/queue")}
		assert.Empty(t, checkTree(t, files))
		out, clean := lint(t, writeTree(t, files), "depguard")
		assert.True(t, clean, out)
	})

	t.Run("TOOL-032 a SQL statement in cmd/strait is flagged, wiring file or not", func(t *testing.T) {
		t.Parallel()

		wiring := "cmd/strait/services.go"
		findings := checkTree(t, map[string]string{
			wiring: "package main\n\nconst q = `SELECT id FROM job_runs WHERE id = $1`\n",
			file:   "package main\n\nconst q = \"update jobs set enabled = false\"\n\nconst help = \"Update the settings of a job\"\n",
		})
		requireFinding(t, findings, wiring, sqlRule, "move this SQL to internal/store")
		requireFinding(t, findings, file, sqlRule, "move this SQL to internal/store")
		assert.Len(t, findings, 2, "prose that starts with a SQL word is not SQL")
	})

	t.Run("TOOL-032 every wiring file exists", func(t *testing.T) {
		t.Parallel()

		for _, f := range WiringFiles() {
			_, err := os.Stat(filepath.Join(moduleRoot(), filepath.FromSlash(f)))
			assert.NoError(t, err, f)
		}
	})
}
