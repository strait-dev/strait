//go:build integration

package rest

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/netfault"
)

// The database is away for longer than the retries of one event, which are the
// production ones here.
//
//nolint:paralleltest // shares the package's test database.
func TestDUR445_AuditEventsOutliveADatabaseOutage(t *testing.T) {
	t.Run("DUR-445 events emitted while the database is away reach the Record in order", testAuditDatabaseOutage)
}

func testAuditDatabaseOutage(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	cfg := db.Pool.Config()
	proxy, err := netfault.New(net.JoinHostPort(cfg.ConnConfig.Host, strconv.Itoa(int(cfg.ConnConfig.Port))))
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	host, port, err := net.SplitHostPort(proxy.Addr())
	require.NoError(t, err)
	proxyPort, err := strconv.ParseUint(port, 10, 16)
	require.NoError(t, err)
	cfg.ConnConfig.Host, cfg.ConnConfig.Port, cfg.ConnConfig.Fallbacks = host, uint16(proxyPort), nil
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	key, err := store.DeriveAuditSigningKey("audit-outage-secret")
	require.NoError(t, err)
	queries, direct := store.New(pool), store.New(db.Pool)
	queries.SetAuditSigningKey(key)
	direct.SetAuditSigningKey(key)
	project := testutil.ID("audit-outage-project")
	require.NoError(t, direct.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-audit-outage", Name: "outage"}))

	h := newBackpressureMetricsHarness(t)
	srv := NewServer(ServerDeps{
		Config:  &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:   queries,
		Metrics: h.metrics,
	})
	closeOnCleanup(t, srv)
	requestCtx := context.WithValue(ctx, ctxProjectIDKey, project)
	requestCtx = context.WithValue(requestCtx, ctxActorIDKey, "apikey:outage")
	requestCtx = context.WithValue(requestCtx, ctxActorTypeKey, "api_key")
	written := func() []string {
		rows, err := db.Pool.Query(ctx, `SELECT subject_id FROM record_entries WHERE project_id = $1 ORDER BY seq`, project)
		require.NoError(t, err)
		defer rows.Close()
		var subjects []string
		for rows.Next() {
			var subject string
			require.NoError(t, rows.Scan(&subject))
			subjects = append(subjects, subject)
		}
		require.NoError(t, rows.Err())
		return subjects
	}

	subjects := auditSubjects(40)
	emitSubject(requestCtx, srv, subjects[0])
	require.Eventually(t, func() bool { return len(written()) == 1 }, 10*time.Second, 10*time.Millisecond)

	proxy.Refuse()
	var retries time.Duration
	for _, d := range auditRetryDelays {
		retries += d
	}
	for _, subject := range subjects[1:] {
		emitSubject(requestCtx, srv, subject)
		time.Sleep(3 * retries / time.Duration(len(subjects)))
	}
	require.Len(t, written(), 1, "the database was not away")
	proxy.Heal()

	require.Eventually(t, func() bool { return len(written()) >= len(subjects) }, 20*time.Second, 20*time.Millisecond,
		"the events of the outage never reached the Record")
	srv.Close()
	assert.Equal(t, subjects, written())
	assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	assert.Zero(t, h.total(t, "strait_audit_events_deadlettered_total"))
	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)
	result, err := record.New(direct).Verify(ctx, scope, false)
	require.NoError(t, err)
	assert.True(t, result.Valid, result.Error)
}
