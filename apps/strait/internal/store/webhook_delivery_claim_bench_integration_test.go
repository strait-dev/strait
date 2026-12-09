//go:build integration

package store_test

import (
	"context"
	"fmt"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// BenchmarkClaimDueWebhookDeliveries measures one claim of 50 as the number of
// hosts with pending rows grows. Each claim is rolled back, so every iteration
// meets the same backlog. The claims share one connection and autovacuum is off,
// as a long-running node has its plans cached: a new connection, a vacuum or an
// analyze makes the next claim pay for planning.
func BenchmarkClaimDueWebhookDeliveries(b *testing.B) {
	ctx := context.Background()
	exec := func(b *testing.B, sql string, args ...any) {
		b.Helper()
		_, err := testDB.Pool.Exec(ctx, sql, args...)
		require.NoError(b, err)
	}
	// insert writes n pending rows spread over the hosts, due after delay.
	insert := func(b *testing.B, projectID, prefix string, hosts, n int, delay string) {
		b.Helper()
		exec(b, `INSERT INTO webhook_deliveries (project_id, webhook_url, status, next_retry_at, created_at)
			SELECT $1, 'https://' || $2::text || (g % $3::int) || '.example.com/hook', 'pending',
			       NOW() + $5::interval - g * interval '1 millisecond', NOW() - g * interval '1 millisecond'
			FROM generate_series(1, $4::int) g`, projectID, prefix, hosts, n, delay)
	}

	exec(b, `ALTER TABLE webhook_deliveries SET (autovacuum_enabled = false)`)
	b.Cleanup(func() { exec(b, `ALTER TABLE webhook_deliveries RESET (autovacuum_enabled)`) })

	for _, hosts := range []int{10, 100, 1000} {
		for name, seed := range map[string]func(*testing.B, string){
			// 20,000 rows, all due, spread over the hosts.
			"due": func(b *testing.B, projectID string) {
				b.Helper()
				insert(b, projectID, "due", hosts, 20000, "-1 minute")
			},
			// The hosts wait for a retry an hour away; one other host is due.
			"waiting": func(b *testing.B, projectID string) {
				b.Helper()
				insert(b, projectID, "wait", hosts, 20000, "1 hour")
				insert(b, projectID, "due", 1, 200, "-1 minute")
			},
		} {
			b.Run(fmt.Sprintf("hosts=%d/%s", hosts, name), func(b *testing.B) {
				require.NoError(b, testDB.CleanTables(ctx))
				seed(b, newID())
				exec(b, `VACUUM ANALYZE webhook_deliveries`)

				conn, err := testDB.Pool.Acquire(ctx)
				require.NoError(b, err)
				defer conn.Release()
				claim := func(tx pgx.Tx) int {
					got, err := store.New(tx).ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 50, PerHost: 10})
					require.NoError(b, err)
					return len(got)
				}
				var claimed int
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					tx, err := conn.Begin(ctx)
					require.NoError(b, err)
					b.StartTimer()
					claimed = claim(tx)
					b.StopTimer()
					require.NoError(b, tx.Rollback(ctx))
					b.StartTimer()
				}

				tx, err := conn.Begin(ctx)
				require.NoError(b, err)
				defer func() { _ = tx.Rollback(ctx) }()
				rowsRead := func() (n int) {
					require.NoError(b, tx.QueryRow(ctx, `SELECT seq_tup_read + COALESCE(idx_tup_fetch, 0)
						FROM pg_stat_xact_user_tables WHERE relname = 'webhook_deliveries'`).Scan(&n))
					return n
				}
				before := rowsRead()
				claim(tx)
				b.ReportMetric(float64(rowsRead()-before), "rows-read/op")
				b.ReportMetric(float64(claimed), "claimed/op")
			})
		}
	}
}
