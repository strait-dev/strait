//go:build integration

package queue_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// intakeRun is a run of job named spec, which is how a test finds its row again.
func intakeRun(job *domain.Job, spec string, shape func(*domain.JobRun)) *domain.JobRun {
	expires := time.Now().Add(10 * time.Minute)
	run := &domain.JobRun{
		ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, JobVersion: job.Version, JobVersionID: job.VersionID,
		QueueName: job.Queue, ExecutionMode: job.ExecutionMode, TriggeredBy: domain.TriggerManual,
		Payload: json.RawMessage(`{"spec":"` + spec + `"}`), Tags: map[string]string{"spec": spec},
		Metadata: map[string]string{"route": "test"}, ExpiresAt: &expires, CreatedBy: "apikey:intake",
	}
	if shape != nil {
		shape(run)
	}
	return run
}

// createRuns is CreateRunsInTx in a transaction of its own.
func createRuns(ctx context.Context, q *queue.PgQueQueue, runs []*domain.JobRun) (heldBy []string, err error) {
	err = mustWithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		heldBy, err = q.CreateRunsInTx(txCtx, tx, runs, true)
		return err
	})
	return heldBy, err
}

// intakeRows reads everything the creation of the runs of job wrote, by spec. Ids and clock
// readings differ between two creations, so a time is read as its distance from the creation.
func intakeRows(t *testing.T, ctx context.Context, jobID string) map[string]string {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, `
		SELECT r.tags->>'spec', jsonb_pretty(jsonb_build_object(
			'run', to_jsonb(r) - ARRAY['id', 'definition_id', 'version_id', 'created_at', 'updated_at',
				'scheduled_at', 'queued_at', 'started_at', 'expires_at', 'deadline_at', 'idempotency_key'],
			'keyed', r.idempotency_key IS NOT NULL,
			'scheduled', round(extract(epoch FROM r.scheduled_at - r.created_at) / 10),
			'queued', extract(epoch FROM r.queued_at - r.created_at),
			'expires', round(extract(epoch FROM r.expires_at - r.created_at) / 10),
			'deadline', round(extract(epoch FROM r.deadline_at - r.created_at) / 10),
			'outbox', (SELECT jsonb_agg(jsonb_build_object('topic', o.topic, 'type', o.aggregate_type, 'environment', o.environment_id,
					'payload', o.payload - ARRAY['run_id', 'job_id', 'created_at', 'scheduled_at']))
				FROM event_outbox o WHERE o.aggregate_id = r.id::text),
			'timers', (SELECT jsonb_agg(jsonb_build_object('kind', m.kind, 'fires', m.fire_at = r.deadline_at))
				FROM timers m WHERE m.subject_id = r.id::text),
			'ready', (SELECT jsonb_agg(e.ready_generation) FROM strait_pgque_ready_events e WHERE e.run_id = r.id),
			'key', (SELECT jsonb_agg(k.scope_kind) FROM trigger_keys k WHERE k.run_id = r.id)))
		FROM runs r WHERE r.definition_id = $1`, jobID)
	require.NoError(t, err)
	defer rows.Close()
	written := map[string]string{}
	for rows.Next() {
		var spec, row string
		require.NoError(t, rows.Scan(&spec, &row))
		written[spec] = row
	}
	require.NoError(t, rows.Err())
	return written
}

// A batch and a single trigger must leave the same rows, or one of them is missing a rule the
// other has.
func TestRUNS360_BatchAndSinglePathWriteTheSameRows(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st, q := mustStore(t), mustQueue(t)
	projectID := newID()
	job := func() *domain.Job {
		j := mustCreateJob(t, ctx, st, projectID)
		j.RunTimeoutSecs = 900
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)
		require.NoError(t, st.UpdateJob(ctx, scope, j))
		require.NoError(t, q.PrepareRouteForJob(ctx, j))
		return j
	}
	runsOf := func(job *domain.Job) []*domain.JobRun {
		later := time.Now().Add(time.Hour)
		return []*domain.JobRun{
			intakeRun(job, "due", nil),
			intakeRun(job, "scheduled", func(r *domain.JobRun) { r.ScheduledAt = &later }),
			intakeRun(job, "keyed", func(r *domain.JobRun) { r.IdempotencyKey = "key-" + job.ID }),
			intakeRun(job, "waiting", func(r *domain.JobRun) { r.Status = domain.RunStateWaiting }),
			intakeRun(job, "overrides", func(r *domain.JobRun) {
				r.Priority, r.ConcurrencyKey, r.MaxAttemptsOverride = 7, "customer-1", 9
				r.RunTimeoutSecsOverride, r.TimeoutSecsOverride, r.DebugMode = 120, 20, true
			}),
			intakeRun(job, "bare", func(r *domain.JobRun) {
				r.Payload, r.Metadata, r.ExpiresAt, r.CreatedBy = nil, nil, nil, ""
				r.QueueName, r.ExecutionMode, r.JobVersion, r.JobVersionID = "", "", 0, ""
				r.ExecutionTrace = &domain.ExecutionTrace{}
			}),
		}
	}

	batched, single := job(), job()
	heldBy, err := createRuns(ctx, q, runsOf(batched))
	require.NoError(t, err)
	require.Equal(t, make([]string, 6), heldBy)
	for _, run := range runsOf(single) {
		if run.Status == domain.RunStateWaiting {
			require.NoError(t, st.CreateRun(ctx, run))
			continue
		}
		require.NoError(t, mustWithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
			return q.EnqueueInTx(txCtx, tx, run)
		}))
	}

	fromBatch, fromSingle := intakeRows(t, ctx, batched.ID), intakeRows(t, ctx, single.ID)
	require.Len(t, fromBatch, 6)
	assert.Equal(t, fromSingle, fromBatch)
}

func TestRUNS363_OneIntakeCreatesQueuedScheduledAndWaitingRuns(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st, q := mustStore(t), mustQueue(t)
	job := mustCreateJob(t, ctx, st, newID())
	later := time.Now().Add(time.Hour)
	queued := intakeRun(job, "queued", nil)
	scheduled := intakeRun(job, "scheduled", func(r *domain.JobRun) { r.ScheduledAt = &later })
	waiting := intakeRun(job, "waiting", func(r *domain.JobRun) { r.Status = domain.RunStateWaiting })

	_, err := createRuns(ctx, q, []*domain.JobRun{waiting, scheduled, queued})
	require.NoError(t, err)

	assert.Equal(t, domain.RunStateQueued, queued.Status)
	assert.Equal(t, domain.RunStateScheduled, scheduled.Status)
	assert.Equal(t, domain.RunStateWaiting, waiting.Status)
	for _, run := range []*domain.JobRun{queued, scheduled, waiting} {
		stored, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, run.Status, stored.Status)
	}
	var ready []string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT array_agg(run_id::text) FROM strait_pgque_ready_events`).Scan(&ready))
	assert.Equal(t, []string{queued.ID}, ready, "only the due run has a ready event")
	require.Eventually(t, func() bool {
		claimed, err := q.DequeueN(ctx, 10)
		return err == nil && len(claimed) == 1 && claimed[0].ID == queued.ID
	}, 10*time.Second, 20*time.Millisecond)
}

func TestRUNS361_IntakeGivesAKeyToItsFirstRun(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st, q := mustStore(t), mustQueue(t)
	job := mustCreateJob(t, ctx, st, newID())
	keyed := func(key string) *domain.JobRun {
		return intakeRun(job, "keyed", func(r *domain.JobRun) { r.IdempotencyKey = key })
	}

	first := []*domain.JobRun{keyed("a"), keyed("b"), keyed("a"), keyed("")}
	heldBy, err := createRuns(ctx, q, first)
	require.NoError(t, err)
	assert.Equal(t, []string{"", "", first[0].ID, ""}, heldBy, "the second run with a key answers with the first")

	second := []*domain.JobRun{keyed("c"), keyed("b"), keyed("a"), keyed("c")}
	heldBy, err = createRuns(ctx, q, second)
	require.NoError(t, err)
	assert.Equal(t, []string{"", first[1].ID, first[0].ID, second[0].ID}, heldBy)

	var runs int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs`).Scan(&runs))
	assert.Equal(t, 4, runs)

	// An expired key whose run has ended is free, and one whose run has not is held.
	_, err = testDB.Pool.Exec(ctx, `UPDATE trigger_keys SET expires_at = now() - interval '1 second'`)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `UPDATE runs SET state = 'completed', finished_at = now() WHERE id = $1`, first[0].ID)
	require.NoError(t, err)
	third := []*domain.JobRun{keyed("a"), keyed("b")}
	heldBy, err = createRuns(ctx, q, third)
	require.NoError(t, err)
	assert.Equal(t, []string{"", first[1].ID}, heldBy)
}

func TestRUNS365_CanaryChoosesPerRunOfABatch(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st, q := mustStore(t), mustQueue(t)
	job := mustCreateJob(t, ctx, st, newID())
	scope, err := store.NewProjectScope(job.ProjectID)
	require.NoError(t, err)
	job.EndpointURL = "https://example.com/second-version"
	require.NoError(t, st.UpdateJob(ctx, scope, job))
	require.Equal(t, 2, job.Version)
	const trafficPct = 30
	_, err = testDB.Pool.Exec(ctx, `INSERT INTO canary_deployments (job_id, project_id, source_version, target_version, traffic_pct, status)
		VALUES ($1, $2, 1, 2, $3, 'active')`, job.ID, job.ProjectID, trafficPct)
	require.NoError(t, err)

	versionOf := func(key string) int {
		if domain.CanaryBucket(key) < trafficPct {
			return 2
		}
		return 1
	}
	runs := make([]*domain.JobRun, 200)
	for i := range runs {
		runs[i] = intakeRun(job, strconv.Itoa(i), func(r *domain.JobRun) {
			if i%2 == 0 {
				r.IdempotencyKey = "order-" + strconv.Itoa(i)
			}
		})
	}
	_, err = createRuns(ctx, q, runs)
	require.NoError(t, err)

	onTarget := 0
	for _, run := range runs {
		key := run.IdempotencyKey
		if key == "" {
			key = run.ID
		}
		require.Equal(t, versionOf(key), run.JobVersion, "the single trigger's choice for %s", key)
		if run.JobVersion == 2 {
			onTarget++
		}
	}
	assert.InDelta(t, trafficPct*len(runs)/100, onTarget, 30)

	alone := intakeRun(job, "alone", nil)
	require.NoError(t, q.Enqueue(ctx, alone))
	assert.Equal(t, versionOf(alone.ID), alone.JobVersion)
}

// The wake of the workers is a statement trigger: a batch must fire it once, whatever its size.
func TestRUNS364_ALargeIntakeIsOneStatementAndOneWake(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)
	const size = 25_000

	var wakes atomic.Int64
	counter := &testutil.RoundTrips{ScopedOnly: true}
	cfg := testDB.Pool.Config()
	cfg.ConnConfig.Tracer = counter
	cfg.ConnConfig.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		if n.Message == "strait_queue_wake" {
			wakes.Add(1)
		}
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()
	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "intake-" + newID()})
	job := mustCreateJob(t, ctx, st, newID())
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	trips := func(n int) int64 {
		runs := make([]*domain.JobRun, n)
		for i := range runs {
			runs[i] = intakeRun(job, "bulk", func(r *domain.JobRun) { r.IdempotencyKey = fmt.Sprintf("size-%d-%d", n, i) })
		}
		counter.Reset()
		wakes.Store(0)
		require.NoError(t, store.New(pool).WithTx(counter.Scope(ctx), func(txCtx context.Context, tx store.DBTX) error {
			_, err := q.CreateRunsInTx(txCtx, tx, runs, false)
			return err
		}))
		assert.EqualValues(t, 1, wakes.Load(), "the insert trigger fires once for %d runs", n)
		return counter.Count()
	}
	assert.Equal(t, trips(2), trips(size), "the round trips do not grow with the runs")

	var runs, outbox, ready int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM runs),
		(SELECT count(DISTINCT aggregate_id) FROM event_outbox WHERE topic = 'run.created'),
		(SELECT count(*) FROM strait_pgque_ready_events)`).Scan(&runs, &outbox, &ready))
	assert.Equal(t, size+2, runs)
	assert.Equal(t, size+2, outbox)
	assert.Equal(t, size+2, ready)
}

func TestRUNS366_AnIntakeWithARefusedRunCreatesNothing(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st, q := mustStore(t), mustQueue(t)
	job, foreign := mustCreateJob(t, ctx, st, newID()), mustCreateJob(t, ctx, st, newID())
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	for name, shape := range map[string]func(*domain.JobRun){
		"job of another project":   func(r *domain.JobRun) { r.JobID = foreign.ID },
		"version the job has not":  func(r *domain.JobRun) { r.JobVersion, r.VersionNamed = 99, true },
		"key of a job not in view": func(r *domain.JobRun) { r.JobID, r.IdempotencyKey = foreign.ID, "k" },
	} {
		t.Run(name, func(t *testing.T) {
			_, err := createRuns(ctx, q, []*domain.JobRun{
				intakeRun(job, "good", nil), intakeRun(job, "bad", shape), intakeRun(job, "good too", nil),
			})
			require.Error(t, err)
			if name == "version the job has not" {
				require.ErrorIs(t, err, store.ErrJobVersionNotFound)
			} else {
				require.ErrorIs(t, err, store.ErrJobNotFound)
			}
			var runs, outbox int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM runs), (SELECT count(*) FROM event_outbox WHERE topic = 'run.created')`).Scan(&runs, &outbox))
			assert.Zero(t, runs)
			assert.Zero(t, outbox)
		})
	}
}
