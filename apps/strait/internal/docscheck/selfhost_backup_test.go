package docscheck

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubDocker answers the two dumps of the backup script. Each writes a line before it ends,
// as a dump that breaks halfway does, and ends with the status the test gives it.
const stubDocker = `#!/bin/sh
case "$*" in
"exec strait-postgres pg_dumpall "*) echo "the roles"; exit "$ROLES_STATUS" ;;
"exec strait-postgres pg_dump "*) echo "the database"; exit "$DATABASE_STATUS" ;;
esac
echo "unexpected: docker $*" >&2
exit 64
`

// A backup that failed must say so and must not look like a good one, because the next
// person to read the directory restores from it.
func TestSelfHostBackup(t *testing.T) {
	t.Parallel()

	script, err := filepath.Abs(filepath.Join("..", "..", "..", "..", "packages", "scripts", "selfhost-backup.sh"))
	require.NoError(t, err)

	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "docker"), []byte(stubDocker), 0o700))

	// run backs up into a directory that holds one backup older than the script keeps.
	run := func(t *testing.T, roles, database string) (files []string, output string, err error) {
		t.Helper()
		backups := t.TempDir()
		old := filepath.Join(backups, "strait_20200101_030000.sql.gz")
		require.NoError(t, os.WriteFile(old, nil, 0o600))
		longAgo := time.Now().AddDate(0, 0, -40)
		require.NoError(t, os.Chtimes(old, longAgo, longAgo))

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "sh", script)
		cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
			"BACKUP_DIR="+backups, "CONTAINER=strait-postgres", "ROLES_STATUS="+roles, "DATABASE_STATUS="+database)
		out, runErr := cmd.CombinedOutput()

		entries, err := os.ReadDir(backups)
		require.NoError(t, err)
		for _, entry := range entries {
			files = append(files, filepath.Join(backups, entry.Name()))
		}
		return files, string(out), runErr
	}

	t.Run("TOOL-211 a backup holds the roles and then the database, and replaces the old ones", func(t *testing.T) {
		t.Parallel()
		files, output, err := run(t, "0", "0")

		require.NoError(t, err, output)
		require.Len(t, files, 1)
		assert.Contains(t, output, files[0])
		compressed, err := os.ReadFile(files[0])
		require.NoError(t, err)
		reader, err := gzip.NewReader(bytes.NewReader(compressed))
		require.NoError(t, err)
		dump, err := io.ReadAll(reader)
		require.NoError(t, err)
		assert.Equal(t, "the roles\nthe database\n", string(dump))
	})

	for name, status := range map[string][2]string{
		"the roles":    {"1", "0"},
		"the database": {"0", "1"},
		"both dumps":   {"1", "1"},
	} {
		t.Run("TOOL-211 a backup without "+name+" fails and leaves only the old ones", func(t *testing.T) {
			t.Parallel()
			files, output, err := run(t, status[0], status[1])

			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, output)
			require.Len(t, files, 1)
			assert.Equal(t, "strait_20200101_030000.sql.gz", filepath.Base(files[0]))
			assert.Contains(t, output, "Backup failed")
			assert.NotContains(t, output, "Backup saved")
		})
	}
}
