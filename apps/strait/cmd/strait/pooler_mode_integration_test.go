//go:build integration

package main

import (
	"context"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/testutil"
)

// An api process behind a transaction-mode pooler serves a deployment whose engine
// and gateway connect directly. It connects as the application role, whose
// timeouts come from the role, and its work that spans projects or needs a session
// uses the direct URL.
func TestDB162_APIBehindAPooler(t *testing.T) {
	for name, prepared := range map[string]bool{"prepared statements": true, "no prepared statements": false} {
		t.Run("DB-163 a run triggered through the pooler completes, "+name, func(t *testing.T) {
			ctx := context.Background()
			s, databaseURL := newDeployment(t)
			// The first process migrates the empty database.
			s.start(t, config.ModeEngine)
			s.start(t, config.ModeGateway)
			s.createProject(t, databaseURL)

			conn, err := pgx.Connect(ctx, databaseURL)
			require.NoError(t, err)
			defer func() { _ = conn.Close(ctx) }()
			// The steps the deployment guide gives for the role behind a pooler.
			_, err = conn.Exec(ctx, `SELECT strait_grant_app_role('strait_app')`)
			require.NoError(t, err)
			for setting, value := range map[string]string{
				"statement_timeout": "30s", "lock_timeout": "5s", "idle_in_transaction_session_timeout": "30s",
			} {
				_, err = conn.Exec(ctx, "ALTER ROLE strait_app IN DATABASE "+
					pgx.Identifier{conn.Config().Database}.Sanitize()+" SET "+setting+" = '"+value+"'")
				require.NoError(t, err)
			}

			pooledURL, err := (&testutil.TestDB{ConnStr: databaseURL}).AppPoolerURL(ctx, prepared)
			require.NoError(t, err)
			t.Setenv("DATABASE_URL", pooledURL)
			t.Setenv("DATABASE_DIRECT_URL", databaseURL)
			t.Setenv("DB_PGBOUNCER_MODE", "true")
			t.Setenv("DB_PGBOUNCER_PREPARED_STATEMENTS", strconv.FormatBool(prepared))
			s.start(t, config.ModeAPI)

			s.completesAWorkerRun(t)

			var pooled int
			require.NoError(t, conn.QueryRow(ctx,
				`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND usename = 'strait_app'`).Scan(&pooled))
			require.Positive(t, pooled, "the api process did not connect through the pooler")
		})
	}
}
