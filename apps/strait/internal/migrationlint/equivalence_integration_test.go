//go:build integration

package migrationlint_test

import (
	"context"
	"io"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcexec "github.com/testcontainers/testcontainers-go/exec"

	"strait/internal/store"
	"strait/internal/testutil"
)

var (
	dumpEntryStart = regexp.MustCompile(`\n--\n-- Name: `)
	dumpTimestamp  = regexp.MustCompile(`'\d{4}-\d{2}-\d{2} [0-9:.+]+'`)
)

// TestSchemaEquivalence pins that the baseline files build the database the frozen v1 history
// builds: the same objects under the same names, the same grants, and the same seed rows.
//
// It holds while the baseline is a copy of the v1 schema. A change that reshapes the baseline
// replaces this test with the conformance tests of the new shape.
func TestSchemaEquivalence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	// A fresh container, because pg_dump runs inside it.
	tdb, err := testutil.SetupFreshTestDB(ctx, migrationsRelPath)
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)

	// SetupFreshTestDB leaves the strait_app role on the server, so both histories below run
	// their role-dependent grants. The publication does the same for the CDC block.
	migrated := func(database string, source *string) {
		t.Helper()
		_, err := tdb.Pool.Exec(ctx, "CREATE DATABASE "+database)
		require.NoError(t, err)
		u, err := url.Parse(tdb.ConnStr)
		require.NoError(t, err)
		u.Path = "/" + database

		pool, err := pgxpool.New(ctx, u.String())
		require.NoError(t, err)
		defer pool.Close()
		_, err = pool.Exec(ctx, "CREATE PUBLICATION sequin_strait_pub FOR ALL TABLES")
		require.NoError(t, err)

		opts := store.MigrationOptions{DatabaseURL: u.String(), Mode: store.MigrationModeAuto}
		if source != nil {
			opts.Source = os.DirFS(*source)
		}
		require.NoError(t, store.RunMigrations(ctx, opts))
	}
	v1Source := migrationsRelPath + "/v1"
	migrated("equivalence_v1", &v1Source)
	migrated("equivalence_v2", nil)

	dump := func(database string, args ...string) string {
		t.Helper()
		cmd := append([]string{
			"pg_dump", "-U", "test", "-d", database, "--exclude-table=" + store.MigrationsTable + "*",
		}, args...)
		code, out, err := tdb.Container.Exec(ctx, cmd, tcexec.Multiplexed())
		require.NoError(t, err)
		body, err := io.ReadAll(out)
		require.NoError(t, err)
		require.Zero(t, code, "pg_dump %s: %s", database, body)
		return string(body)
	}

	t.Run("the schema dumps are equal", func(t *testing.T) {
		// Objects are compared as a set: creation order differs between the two histories.
		entries := func(database string) []string {
			parts := dumpEntryStart.Split(dump(database, "--schema-only"), -1)
			require.Greater(t, len(parts), 500, "the dump of %s is split into one entry per object", database)
			out := make([]string, 0, len(parts)-1)
			for _, part := range parts[1:] {
				var lines []string
				for line := range strings.SplitSeq(part, "\n") {
					// pg_dump fences each dump with a random restrict key.
					if line == "" || line == "--" || strings.HasPrefix(line, `\unrestrict`) || strings.HasPrefix(line, "-- PostgreSQL database dump") {
						continue
					}
					lines = append(lines, line)
				}
				out = append(out, strings.Join(lines, "\n"))
			}
			sort.Strings(out)
			return out
		}

		v1, v2 := entries("equivalence_v1"), entries("equivalence_v2")

		assert.Empty(t, shapeDiff(v1, v2))
		assert.Len(t, v2, len(v1))
	})

	t.Run("the seed rows and sequence positions are equal", func(t *testing.T) {
		seeds := func(database string) []string {
			var out []string
			for line := range strings.SplitSeq(dump(database, "--data-only", "--column-inserts"), "\n") {
				if strings.HasPrefix(line, "INSERT INTO") || strings.HasPrefix(line, "SELECT pg_catalog.setval") {
					out = append(out, dumpTimestamp.ReplaceAllString(line, "'<time>'"))
				}
			}
			sort.Strings(out)
			require.NotEmpty(t, out)
			return out
		}

		assert.Equal(t, seeds("equivalence_v1"), seeds("equivalence_v2"))
	})
}
