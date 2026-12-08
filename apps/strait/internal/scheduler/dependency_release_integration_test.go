//go:build integration

package scheduler_test

import (
	"context"
	"log/slog"
	"testing"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type heldFixture struct {
	t          *testing.T
	ctx        context.Context
	q          *store.Queries
	dependency *domain.Job
	dependent  *domain.Job
	sweep      *scheduler.DependencyRelease
}

func newHeldFixture(t *testing.T, condition string) heldFixture {
	t.Helper()
	ctx := context.Background()
	db := getTestDB(t)
	intTestClean(t, ctx)
	q := store.New(db.Pool)

	projectID := intNewID()
	f := heldFixture{
		t:          t,
		ctx:        ctx,
		q:          q,
		dependency: intCreateJob(t, ctx, q, projectID),
		dependent:  intCreateJob(t, ctx, q, projectID),
		sweep: scheduler.NewDependencyRelease(q, scheduler.DependencyReleaseConfig{
			Logger: slog.New(slog.DiscardHandler),
		}).WithAdvisoryLocker(q),
	}
	require.NoError(t, q.CreateJobDependency(ctx, &domain.JobDependency{
		JobID:          f.dependent.ID,
		DependsOnJobID: f.dependency.ID,
		Condition:      condition,
	}))
	return f
}

func (f heldFixture) exec(query string, args ...any) {
	f.t.Helper()
	_, err := getTestDB(f.t).Pool.Exec(f.ctx, query, args...)
	require.NoError(f.t, err)
}

// heldRun stores a run of the dependent job, created waiting and never started, that waits on the
// run of the dependency job with the same idempotency key.
func (f heldFixture) heldRun(key string) string {
	f.t.Helper()
	id := intNewID()
	f.exec(`INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, idempotency_key)
		VALUES ($1, $2, $3, 'waiting', 1, 'manual', $4)`, id, f.dependent.ID, f.dependent.ProjectID, key)
	return id
}

// dependencyRun stores a run of the dependency job in a final state.
func (f heldFixture) dependencyRun(key string, state domain.RunStateName) {
	f.t.Helper()
	var reason *string
	if state == domain.RunStateFailed {
		reason = new("job_error")
	}
	f.exec(`INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, idempotency_key, finished_at, failure_reason)
		VALUES ($1, $2, $3, $4, 1, 'manual', $5, now(), $6)`,
		intNewID(), f.dependency.ID, f.dependency.ProjectID, string(state), key, reason)
}

func (f heldFixture) state(runID string) domain.RunStateName {
	f.t.Helper()
	state, err := f.q.GetRunStatus(f.ctx, runID)
	require.NoError(f.t, err)
	return state
}

// DEPREL-020: a trigger that read the gate before the dependency ended and inserted its run after
// the callback's pass listed leaves a held run nobody lists again. The sweep queues it.
func TestDependencyRelease_QueuesRunInsertedAfterTheDependencyEnded(t *testing.T) {
	f := newHeldFixture(t, "completed")
	f.dependencyRun("race-1", domain.RunStateCompleted)
	run := f.heldRun("race-1")

	released, err := f.sweep.RunOnce(f.ctx)
	require.NoError(t, err)

	assert.Equal(t, 1, released)
	assert.Equal(t, domain.RunStateQueued, f.state(run))
	var generation int64
	require.NoError(t, getTestDB(t).Pool.QueryRow(f.ctx, `SELECT ready_generation FROM runs WHERE id = $1`, run).Scan(&generation))
	assert.Positive(t, generation, "a queued run needs a new ready generation, or no ready event is sent for it")
}

// DEPREL-021: a run is queued only when its dependency ended with the condition of the dependency,
// and the others stay held through any number of passes.
func TestDependencyRelease_KeepsRunsWhoseDependenciesAreUnmet(t *testing.T) {
	f := newHeldFixture(t, "completed")
	pending := f.heldRun("pending")
	failedDep := f.heldRun("failed-dep")
	f.dependencyRun("failed-dep", domain.RunStateFailed)
	met := f.heldRun("met")
	f.dependencyRun("met", domain.RunStateCompleted)

	for range 3 {
		_, err := f.sweep.RunOnce(f.ctx)
		require.NoError(t, err)
	}

	assert.Equal(t, domain.RunStateWaiting, f.state(pending), "its dependency has not ended")
	assert.Equal(t, domain.RunStateWaiting, f.state(failedDep), "the condition is completed")
	assert.Equal(t, domain.RunStateQueued, f.state(met))
}

// DEPREL-022: the callback lists the oldest 1000 held runs of the dependent jobs, whatever
// dependency each waits on. More than 1000 older runs on a dependency that has not ended hide a
// newer run whose dependency did. The sweep pages past them.
func TestDependencyRelease_QueuesRunBehindMoreThanThousandOlderHeldRuns(t *testing.T) {
	f := newHeldFixture(t, "completed")
	f.exec(`INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, idempotency_key, created_at)
		SELECT uuidv7(), $1, $2, 'waiting', 1, 'manual', 'older-' || n, now() - interval '1 hour' + n * interval '1 millisecond'
		FROM generate_series(1, 1001) AS n`, f.dependent.ID, f.dependent.ProjectID)
	newer := f.heldRun("newer")
	f.dependencyRun("newer", domain.RunStateCompleted)

	window, err := f.q.ListWaitingRunsByJobIDs(f.ctx, []string{f.dependent.ID}, 1000)
	require.NoError(t, err)
	for _, run := range window {
		require.NotEqual(t, newer, run.ID, "the callback's list reaches the run; the case needs more older runs")
	}

	var released int
	for range 4 {
		n, err := f.sweep.RunOnce(f.ctx)
		require.NoError(t, err)
		released += n
	}

	assert.Equal(t, 1, released)
	assert.Equal(t, domain.RunStateQueued, f.state(newer))
	var held int
	require.NoError(t, getTestDB(t).Pool.QueryRow(f.ctx,
		`SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'waiting'`, f.dependent.ID).Scan(&held))
	assert.Equal(t, 1001, held, "the older runs wait on dependencies that have not ended")
}

// racingMoves queues the runs through the fast path first, as the callback's pass does when it
// beats the sweep between its read and its write.
type racingMoves struct {
	*store.Queries
}

func (r racingMoves) UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	if err := r.Queries.UpdateRunStatus(ctx, id, from, to, nil); err != nil {
		return err
	}
	return r.Queries.UpdateRunStatus(ctx, id, from, to, fields)
}

// startsFirst starts the run the sweep is about to queue and has it open a wait, as a claim, an
// event wait and the heartbeat of a worker do between the sweep's read and its write.
type startsFirst struct {
	*store.Queries
	exec func(sql string, args ...any)
}

func (r startsFirst) UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	r.exec(`UPDATE runs SET started_at = now() WHERE id = $1`, id)
	return r.Queries.UpdateRunStatus(ctx, id, from, to, fields)
}

// DEPREL-023: a run the callback queued between the sweep's read and its write is no failure and
// no second release: the store answers a move that had already happened without writing it again.
// The sweep counts that answer as a release; the count is a metric, the run is queued once.
func TestDependencyRelease_RunQueuedByTheCallbackFirstIsNotAnError(t *testing.T) {
	f := newHeldFixture(t, "completed")
	run := f.heldRun("both")
	f.dependencyRun("both", domain.RunStateCompleted)
	sweep := scheduler.NewDependencyRelease(racingMoves{f.q}, scheduler.DependencyReleaseConfig{
		Logger: slog.New(slog.DiscardHandler),
	}).WithAdvisoryLocker(f.q)
	readyGeneration := func() int64 {
		var generation int64
		require.NoError(t, getTestDB(t).Pool.QueryRow(f.ctx, `SELECT ready_generation FROM runs WHERE id = $1`, run).Scan(&generation))
		return generation
	}
	before := readyGeneration()

	_, err := sweep.RunOnce(f.ctx)
	require.NoError(t, err)

	assert.Equal(t, domain.RunStateQueued, f.state(run))
	assert.Equal(t, before+1, readyGeneration(), "the run was queued once, so one ready event is owed")
}

// DEPREL-025: a run that started and opened a wait after the sweep listed it is waiting again,
// and the sweep does not queue it.
func TestDependencyRelease_DoesNotQueueARunThatStartedSinceTheList(t *testing.T) {
	f := newHeldFixture(t, "completed")
	run := f.heldRun("started-meanwhile")
	f.dependencyRun("started-meanwhile", domain.RunStateCompleted)
	sweep := scheduler.NewDependencyRelease(startsFirst{Queries: f.q, exec: f.exec}, scheduler.DependencyReleaseConfig{
		Logger: slog.New(slog.DiscardHandler),
	}).WithAdvisoryLocker(f.q)

	released, err := sweep.RunOnce(f.ctx)
	require.NoError(t, err)

	assert.Zero(t, released)
	assert.Equal(t, domain.RunStateWaiting, f.state(run), "a started run waits for what it opened, not for the dependency")
}

// DEPREL-024: a run that waits for an event or a child, which started, and a snoozed run are not
// held on a dependency and are left to their own wake even when the job has dependencies met.
func TestDependencyRelease_LeavesEventWaitsAndSnoozesAlone(t *testing.T) {
	f := newHeldFixture(t, "completed")
	f.dependencyRun("wait-event", domain.RunStateCompleted)
	f.dependencyRun("wait-snooze", domain.RunStateCompleted)
	eventWait, snoozed := intNewID(), intNewID()
	f.exec(`INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, idempotency_key, started_at)
		VALUES ($1, $2, $3, 'waiting', 1, 'manual', 'wait-event', now())`, eventWait, f.dependent.ID, f.dependent.ProjectID)
	f.exec(`INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, idempotency_key, next_retry_at)
		VALUES ($1, $2, $3, 'waiting', 1, 'manual', 'wait-snooze', now() + interval '1 hour')`, snoozed, f.dependent.ID, f.dependent.ProjectID)

	released, err := f.sweep.RunOnce(f.ctx)
	require.NoError(t, err)

	assert.Zero(t, released)
	assert.Equal(t, domain.RunStateWaiting, f.state(eventWait))
	assert.Equal(t, domain.RunStateWaiting, f.state(snoozed))
}
