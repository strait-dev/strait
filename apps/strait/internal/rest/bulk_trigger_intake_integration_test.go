//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

type bulkIntakeFixture struct {
	t   *testing.T
	db  *testutil.TestDB
	st  *store.Queries
	srv *Server
}

func newBulkIntakeFixture(t *testing.T) *bulkIntakeFixture {
	t.Helper()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(context.Background()))
	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: appRoleScopedPool(t, db),
	})
	closeOnCleanup(t, srv)
	withRunControls(t, srv)
	return &bulkIntakeFixture{t: t, db: db, st: st, srv: srv}
}

// job creates a job in a project of its own, with the columns set on it.
func (f *bulkIntakeFixture) job(projectSettings, jobColumns string) *domain.Job {
	f.t.Helper()
	ctx := context.Background()
	projectID := uuid.Must(uuid.NewV7()).String()
	require.NoError(f.t, f.st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-bulk-intake", Name: "bulk intake"}))
	job := testutil.MustCreateJob(f.t, ctx, f.st, &testutil.JobOpts{ProjectID: &projectID})
	if projectSettings != "" {
		_, err := f.db.Pool.Exec(ctx, `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, `+projectSettings+`)`, projectID)
		require.NoError(f.t, err)
	}
	if jobColumns != "" {
		_, err := f.db.Pool.Exec(ctx, `UPDATE jobs SET `+jobColumns+` WHERE id = $1`, job.ID)
		require.NoError(f.t, err)
	}
	return job
}

func (f *bulkIntakeFixture) bulk(job *domain.Job, items ...BulkTriggerItem) (*BulkTriggerJobOutput, int) {
	f.t.Helper()
	out, status, err := bulkTriggerRequestTx(f.t, f.srv, job.ProjectID, job.ID, items)
	require.NoError(f.t, err)
	return out, status
}

func (f *bulkIntakeFixture) count(query string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.db.Pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

func (f *bulkIntakeFixture) runs(job *domain.Job) int {
	f.t.Helper()
	return f.count(`SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID)
}

func bulkPayload(n int) json.RawMessage { return json.RawMessage(fmt.Sprintf(`{"n":%d}`, n)) }

func TestRUNS361_BulkKeyHitsInsideAndAcrossBatches(t *testing.T) {
	f := newBulkIntakeFixture(t)
	job := f.job("", "")

	first, status := f.bulk(job,
		BulkTriggerItem{Payload: bulkPayload(1), IdempotencyKey: "a"},
		BulkTriggerItem{Payload: bulkPayload(2)},
		BulkTriggerItem{Payload: bulkPayload(3), IdempotencyKey: "a"},
		BulkTriggerItem{Payload: bulkPayload(4), IdempotencyKey: "b"},
	)
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, 3, first.Body.Created)
	assert.Equal(t, 4, first.Body.Total)
	a, b := first.Body.Results[0], first.Body.Results[3]
	assert.False(t, a.IdempotencyHit)
	assert.Equal(t, BulkTriggerResult{ID: a.ID, Status: "queued", IdempotencyHit: true}, first.Body.Results[2])

	second, status := f.bulk(job,
		BulkTriggerItem{Payload: bulkPayload(5), IdempotencyKey: "b"},
		BulkTriggerItem{Payload: bulkPayload(6), IdempotencyKey: "c"},
		BulkTriggerItem{Payload: bulkPayload(7), IdempotencyKey: "a"},
	)
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, 1, second.Body.Created)
	assert.Equal(t, BulkTriggerResult{ID: b.ID, Status: "queued", IdempotencyHit: true}, second.Body.Results[0])
	assert.False(t, second.Body.Results[1].IdempotencyHit)
	assert.Equal(t, BulkTriggerResult{ID: a.ID, Status: "queued", IdempotencyHit: true}, second.Body.Results[2])
	assert.Equal(t, 4, f.runs(job))

	assert.Equal(t, 1, f.count(`SELECT created_count FROM batch_operations WHERE id = $1`, second.Body.BatchID))
}

// The runs of the earlier items of a request count toward the limits of the later ones, and a
// request that crosses a limit midway keeps nothing.
func TestRUNS362_LimitsCutABulkTriggerOffMidBatch(t *testing.T) {
	f := newBulkIntakeFixture(t)
	for name, limited := range map[string]struct {
		settings, columns, message string
	}{
		"queued quota": {settings: "5", message: "project queued quota exceeded"},
		"rate limit":   {columns: "rate_limit_max = 5, rate_limit_window_secs = 600", message: "job rate limit exceeded"},
	} {
		t.Run(name, func(t *testing.T) {
			job := f.job(limited.settings, limited.columns)
			_, status := f.bulk(job, BulkTriggerItem{Payload: bulkPayload(1), IdempotencyKey: "held"}, BulkTriggerItem{Payload: bulkPayload(2)})
			require.Equal(t, http.StatusOK, status)

			fresh := func(n int) []BulkTriggerItem {
				items := []BulkTriggerItem{
					{Payload: bulkPayload(3), IdempotencyKey: "held"},
					{Payload: bulkPayload(4), IdempotencyKey: "new"},
					{Payload: bulkPayload(5), IdempotencyKey: "new"},
				}
				for i := 1; i < n; i++ {
					items = append(items, BulkTriggerItem{Payload: bulkPayload(10 + i)})
				}
				return items
			}
			_, status, err := bulkTriggerRequestTx(t, f.srv, job.ProjectID, job.ID, fresh(4))
			require.ErrorContains(t, err, limited.message)
			assert.Equal(t, http.StatusTooManyRequests, status)
			assert.Equal(t, 2, f.runs(job), "the items under the limit are not kept")
			assert.Zero(t, f.count(`SELECT count(*) FROM trigger_keys WHERE project_id = $1 AND key = 'new'`, job.ProjectID))

			out, status := f.bulk(job, fresh(3)...)
			require.Equal(t, http.StatusOK, status, "a repeated key takes no room")
			assert.Equal(t, 3, out.Body.Created)
			assert.Equal(t, 5, f.runs(job))
		})
	}
}

func TestRUNS367_BulkPayloadDedupLooksAllItemsUpTogether(t *testing.T) {
	f := newBulkIntakeFixture(t)
	job := f.job("", "dedup_window_secs = 600")

	before, status := f.bulk(job, BulkTriggerItem{Payload: json.RawMessage(`{"n":1}`)}, BulkTriggerItem{Payload: json.RawMessage(`{"n":2}`)})
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, 2, before.Body.Created)

	out, status := f.bulk(job,
		BulkTriggerItem{Payload: json.RawMessage(`{"n":2}`), IdempotencyKey: "k"},
		BulkTriggerItem{Payload: json.RawMessage(`{"n":3}`)},
		BulkTriggerItem{Payload: json.RawMessage(`{"n":3.0}`)},
		BulkTriggerItem{Payload: json.RawMessage(`{"n":1}`)},
	)
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, 1, out.Body.Created)
	assert.Equal(t, BulkTriggerResult{ID: before.Body.Results[1].ID, Status: "queued"}, out.Body.Results[0])
	assert.Equal(t, out.Body.Results[1], out.Body.Results[2], "the database finds 3 and 3.0 equal")
	assert.Equal(t, BulkTriggerResult{ID: before.Body.Results[0].ID, Status: "queued"}, out.Body.Results[3])

	old, err := f.db.Pool.Exec(context.Background(), `UPDATE runs SET created_at = now() - interval '1 hour' WHERE definition_id = $1`, job.ID)
	require.NoError(t, err)
	require.EqualValues(t, 3, old.RowsAffected())
	again, status := f.bulk(job, BulkTriggerItem{Payload: json.RawMessage(`{"n":1}`)})
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, 1, again.Body.Created, "a run from before the window does not count")
}

func TestRUNS368_BulkTriggerRoundTripsDoNotGrowWithItems(t *testing.T) {
	ctx := context.Background()
	f := newBulkIntakeFixture(t)
	counter := &testutil.RoundTrips{ScopedOnly: true}
	pool, err := f.db.TracedPool(ctx, counter)
	require.NoError(t, err)
	defer pool.Close()
	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "bulk-round-trips"})
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:  store.NewWithContextRouting(platformDefaultPool{store.NewScopedPool(pool, pool, false)}), Queue: q,
	})
	closeOnCleanup(t, srv)

	for name, limited := range map[string]struct {
		keyed             bool
		settings, columns string
	}{
		"plain":                             {},
		"keys":                              {keyed: true},
		"quota":                             {settings: "10000"},
		"rate limit":                        {columns: "rate_limit_max = 10000, rate_limit_window_secs = 60"},
		"keys, quota, rate limit and dedup": {keyed: true, settings: "10000", columns: "dedup_window_secs = 600, rate_limit_max = 10000, rate_limit_window_secs = 60"},
	} {
		t.Run(name, func(t *testing.T) {
			job := f.job(limited.settings, limited.columns)
			require.NoError(t, q.PrepareRouteForJob(ctx, job))
			trips := func(n int) int64 {
				items := make([]BulkTriggerItem, n)
				for i := range items {
					items[i].Payload = json.RawMessage(fmt.Sprintf(`{"size":%d,"n":%d}`, n, i))
					if limited.keyed {
						items[i].IdempotencyKey = fmt.Sprintf("%d-%d", n, i)
					}
				}
				requestCtx := context.WithValue(counter.Scope(ctx), ctxProjectIDKey, job.ProjectID)
				counter.Reset()
				out, err := srv.handleBulkTriggerJob(requestCtx, &BulkTriggerJobInput{JobID: job.ID, Body: BulkTriggerRequest{Items: items}})
				require.NoError(t, err)
				require.Equal(t, n, out.Body.Created)
				return counter.Count()
			}
			trips(1) // Fills the job and quota caches.
			two, hundred, most := trips(2), trips(100), trips(500)
			assert.Equal(t, two, hundred)
			assert.Equal(t, hundred, most)
			assert.Equal(t, 603, f.runs(job))
		})
	}
}
