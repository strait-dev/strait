//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// liveCountsOnly is an analytics backend that reads what ClickHouse does not hold: the jobs as they are now.
type liveCountsOnly struct {
	AnalyticsStore

	live clickhouse.LiveCounter
}

func (b liveCountsOnly) GetPerformanceAnalyticsScoped(ctx context.Context, scope store.ProjectScope, _ int) (*store.PerformanceAnalytics, error) {
	total, _, err := b.live.CountJobs(ctx, scope.ProjectID())
	return &store.PerformanceAnalytics{HealthSummary: store.HealthSummary{TotalJobs: total}}, err
}

// Reads run without a request transaction. These drive them through the router
// on a role row level security applies to.
func TestProjectReadsWithoutATransaction(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	admin := store.New(db.Pool)
	const orgID = "org-project-reads"
	projectA, projectB := testutil.ID("project-reads-a"), testutil.ID("project-reads-b")
	for _, id := range []string{projectA, projectB} {
		require.NoError(t, admin.CreateProject(ctx, &domain.Project{ID: id, OrgID: orgID, Name: id}))
		require.NoError(t, admin.CreateAPIKey(ctx, &domain.APIKey{
			ProjectID: id,
			OrgID:     orgID,
			Name:      "key of " + id,
			KeyHash:   "hash-" + uuid.Must(uuid.NewV7()).String(),
			KeyPrefix: "strait_test",
			Scopes:    []string{domain.PermissionJobsRead},
		}))
	}
	jobA := testutil.MustCreateJob(t, ctx, admin, &testutil.JobOpts{ProjectID: &projectA})
	jobB := testutil.MustCreateJob(t, ctx, admin, &testutil.JobOpts{ProjectID: &projectB})

	counter := &testutil.RoundTrips{ScopedOnly: true}
	cfg, err := pgxpool.ParseConfig(db.ConnStr)
	require.NoError(t, err)
	cfg.MaxConns = 1
	cfg.ConnConfig.Tracer = counter
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE strait_app`)
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	analyticsCfg := cfg.Copy()
	analyticsCfg.ConnConfig.Tracer = nil
	analytics, err := pgxpool.NewWithConfig(ctx, analyticsCfg)
	require.NoError(t, err)
	t.Cleanup(analytics.Close)

	srv := NewServer(ServerDeps{
		Config:         &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:          store.NewWithContextRouting(pool),
		Queue:          newTriggerLimitPgQueQueue(t, db),
		TxPool:         pool,
		AnalyticsDB:    analytics,
		AnalyticsStore: liveCountsOnly{live: clickhouse.NewPgHealthAdapter(analytics)},
	})
	closeOnCleanup(t, srv)

	get := func(path, projectID string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(counter.Scope(ctx), http.MethodGet, path, nil)
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		rec := httptest.NewRecorder()
		publicidtest.Customer(srv).ServeHTTP(rec, req)
		return rec
	}

	t.Run("REST-183 a read costs one round trip per statement", func(t *testing.T) {
		require.Equal(t, http.StatusOK, get("/v2/jobs/"+jobA.ID, projectA).Code)
		counter.Reset()
		rec := get("/v2/jobs/"+jobA.ID, projectA)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.EqualValues(t, 1, counter.Count())
	})

	t.Run("DB-089 a read of another project's row is not found", func(t *testing.T) {
		rec := get("/v2/jobs/"+jobB.ID, projectA)
		assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	})

	t.Run("ACC-128 an organization's key list spans its projects", func(t *testing.T) {
		rec := get("/v2/api-keys?organization_id="+orgID, projectA)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "key of "+projectA)
		assert.Contains(t, rec.Body.String(), "key of "+projectB)

		own := get("/v2/api-keys", projectA)
		require.Equal(t, http.StatusOK, own.Code, own.Body.String())
		assert.NotContains(t, own.Body.String(), "key of "+projectB)
	})

	t.Run("DB-098 analytics reads take no connection of the API pool", func(t *testing.T) {
		held, err := pool.Acquire(ctx)
		require.NoError(t, err)
		defer held.Release()

		rec := get("/v2/analytics/performance", projectA)
		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	})

	t.Run("DB-098 a full analytics pool leaves other reads their connections", func(t *testing.T) {
		held, err := analytics.Acquire(ctx)
		require.NoError(t, err)
		defer held.Release()

		rec := get("/v2/analytics/performance", projectA)
		assert.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
		assert.Equal(t, http.StatusOK, get("/v2/jobs/"+jobA.ID, projectA).Code)
	})

	t.Run("REST-115 a read that gets no connection is told to retry", func(t *testing.T) {
		held, err := pool.Acquire(ctx)
		require.NoError(t, err)
		defer held.Release()

		rec := get("/v2/jobs/"+jobA.ID, projectA)
		assert.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
		assert.NotEmpty(t, rec.Header().Get("Retry-After"))
	})
}

// A read has no transaction whose commit would fail, so a handler that drops a
// statement's error could answer success with part of the data missing.
func TestProjectReadFailsWhenAStatementFailed(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	pool, err := pgxpool.New(ctx, db.ConnStr)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	routed := store.NewWithContextRouting(pool)
	projectID := testutil.ID("project-read-failure")

	// ignoresFailure answers 200 although its read failed.
	ignoresFailure := func(w http.ResponseWriter, r *http.Request) {
		_, _ = routed.GetJob(r.Context(), "not-a-uuid")
		respondJSON(w, http.StatusOK, map[string]string{"half": "a response"})
	}
	cases := []struct {
		name       string
		handler    http.HandlerFunc
		shed       bool
		wantStatus int
		wantBody   bool
	}{
		{name: "REST-190 a success built over a failed statement is a 500", handler: ignoresFailure, wantStatus: http.StatusInternalServerError},
		{
			name: "REST-190 a retryable failure asks the caller to retry",
			handler: func(w http.ResponseWriter, r *http.Request) {
				gone, cancel := context.WithCancel(r.Context())
				cancel()
				_, _ = routed.GetJob(gone, testutil.ID("any-job"))
				respondJSON(w, http.StatusOK, map[string]string{"half": "a response"})
			},
			shed:       true,
			wantStatus: http.StatusTooManyRequests,
		},
		{
			name: "REST-190 the handler's own error answer is kept",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = routed.GetJob(r.Context(), "not-a-uuid")
				respondError(w, r, http.StatusNotFound, "half a response")
			},
			wantStatus: http.StatusNotFound,
			wantBody:   true,
		},
		{
			name: "REST-190 a row that is not there is not a failure",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = routed.GetJob(r.Context(), testutil.ID("no-such-job"))
				respondJSON(w, http.StatusOK, map[string]string{"half": "a response"})
			},
			wantStatus: http.StatusOK,
			wantBody:   true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewServer(ServerDeps{
				Config: &config.Config{
					InternalSecret:         "test-secret-value",
					JWTSigningKey:          testJWTSigningKey,
					DBBackpressureDisabled: !tc.shed,
				},
				Store:  routed,
				Queue:  newTriggerLimitPgQueQueue(t, db),
				TxPool: pool,
			})
			closeOnCleanup(t, srv)

			req := httptest.NewRequestWithContext(context.WithValue(ctx, ctxProjectIDKey, projectID), http.MethodGet, "/v2/any", nil)
			rec := httptest.NewRecorder()
			srv.rlsTxMiddleware(tc.handler).ServeHTTP(rec, req)

			assert.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			if tc.wantBody {
				assert.Contains(t, rec.Body.String(), "a response")
			} else {
				assert.NotContains(t, rec.Body.String(), "a response")
			}
		})
	}
}
