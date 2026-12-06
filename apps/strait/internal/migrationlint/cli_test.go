package migrationlint

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeMigrations(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600))
	}
	return dir
}

func TestRunReportAndExitCode(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-023 a clean folder prints nothing and exits 0", func(t *testing.T) {
		t.Parallel()
		dir := writeMigrations(t, map[string]string{
			"000400_ok.up.sql":   "CREATE INDEX CONCURRENTLY idx_ok ON jobs (id);",
			"000400_ok.down.sql": "DROP INDEX CONCURRENTLY IF EXISTS idx_ok;",
		})
		var out bytes.Buffer

		code := Run(&out, dir, 326)

		assert.Equal(t, ExitClean, code)
		assert.Empty(t, out.String())
	})

	t.Run("TOOL-023 each finding prints file:line [rule] message and the statement, and the exit code is 1", func(t *testing.T) {
		t.Parallel()
		dir := writeMigrations(t, map[string]string{
			"000400_bad.up.sql":   "ALTER TABLE t ADD COLUMN x INT;\nCREATE INDEX idx_bad ON job_runs (id);\n",
			"000400_bad.down.sql": "DROP INDEX CONCURRENTLY IF EXISTS idx_bad;",
		})
		var out bytes.Buffer

		code := Run(&out, dir, 326)

		assert.Equal(t, ExitFindings, code)
		lines := strings.Split(strings.TrimRight(out.String(), "\n"), "\n")
		require.GreaterOrEqual(t, len(lines), 3)
		assert.Regexp(t, `000400_bad\.up\.sql:2 \[create-index-non-concurrent\] .+`, lines[0])
		assert.Equal(t, "    CREATE INDEX idx_bad ON job_runs (id)", lines[1], "the statement text follows on its own indented line")
		assert.Equal(t, "migrationlint: 1 finding(s)", lines[len(lines)-1])
	})

	t.Run("TOOL-023 the statement text is cut at 140 characters", func(t *testing.T) {
		t.Parallel()
		cols := strings.Repeat("a_long_column_name, ", 20)
		dir := writeMigrations(t, map[string]string{
			"000400_long.up.sql":   "CREATE INDEX idx_long ON job_runs (" + cols + "id);",
			"000400_long.down.sql": "SELECT 1;",
		})
		var out bytes.Buffer

		code := Run(&out, dir, 326)

		require.Equal(t, ExitFindings, code)
		lines := strings.Split(out.String(), "\n")
		statement := strings.TrimPrefix(lines[1], "    ")
		assert.Equal(t, 140+len("…"), len(statement), "140 characters plus the ellipsis")
		assert.True(t, strings.HasSuffix(statement, "…"))
	})

	t.Run("TOOL-023 findings in migrations at or below the cutoff are history and do not fail the run", func(t *testing.T) {
		t.Parallel()
		dir := writeMigrations(t, map[string]string{
			"000100_old.up.sql":   "CREATE INDEX idx_old ON job_runs (id);",
			"000100_old.down.sql": "SELECT 1;",
		})
		var out bytes.Buffer

		assert.Equal(t, ExitClean, Run(&out, dir, 326))
		assert.Equal(t, ExitFindings, Run(&out, dir, 99), "the same file fails once the cutoff is below it")
	})

	t.Run("TOOL-023 an up file with no down file is a finding", func(t *testing.T) {
		t.Parallel()
		dir := writeMigrations(t, map[string]string{"000401_lonely.up.sql": "SELECT 1;"})
		var out bytes.Buffer

		assert.Equal(t, ExitFindings, Run(&out, dir, 326))
		assert.Contains(t, out.String(), "[unpaired-migration]")
	})

	t.Run("TOOL-023 a folder that cannot be read exits 2", func(t *testing.T) {
		t.Parallel()
		var out bytes.Buffer

		assert.Equal(t, ExitError, Run(&out, filepath.Join(t.TempDir(), "missing"), 326))
		assert.Contains(t, out.String(), "migrationlint:")
	})

	t.Run("TOOL-023 the repo migrations exit 0 above the cutoff", func(t *testing.T) {
		t.Parallel()
		var out bytes.Buffer

		assert.Equal(t, ExitClean, Run(&out, filepath.Join("..", "..", "migrations"), BaselineCutoff), out.String())
	})
}
