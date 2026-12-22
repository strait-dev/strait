//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// batchRun returns a running run and the claim generation that holds it.
func batchRun(t *testing.T, ctx context.Context, q *store.Queries, projectID string) (*domain.JobRun, int64) {
	t.Helper()
	run := executingRun(t, ctx, q, projectID)
	testutil.MustRecordCall(t, ctx, q, run)
	var generation int64
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`UPDATE runs SET ready_generation = ready_generation + 1 WHERE id = $1 RETURNING ready_generation`,
		run.ID).Scan(&generation))
	return run, generation
}

func completion(run *domain.JobRun, claim int64) store.RunMove {
	return store.RunMove{
		RunID:  run.ID,
		From:   domain.RunStateRunning,
		To:     domain.RunStateCompleted,
		Claim:  claim,
		Fields: store.RunFields{FinishedAt: store.WriteTime(time.Now()), Result: store.WriteValue(json.RawMessage(`{"ok":true}`))},
	}
}

func deliveryCount(t *testing.T, ctx context.Context, runID string) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM webhook_deliveries WHERE run_id = $1`, runID).Scan(&n))
	return n
}

func runState(t *testing.T, ctx context.Context, q *store.Queries, id string) domain.RunStateName {
	t.Helper()
	got, err := q.GetRun(ctx, id)
	require.NoError(t, err)
	return got.Status
}

func TestMoveRuns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-092 a result that is not JSON fails its move alone", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-batch-bad-result")
		good, goodClaim := batchRun(t, ctx, q, project)
		bad, badClaim := batchRun(t, ctx, q, project)
		badMove := completion(bad, badClaim)
		badMove.Fields.Result = store.WriteValue(json.RawMessage(`{"ok":`))

		results, err := q.MoveRuns(ctx, []store.RunMove{badMove, completion(good, goodClaim)})
		require.NoError(t, err)

		require.Len(t, results, 2)
		require.ErrorContains(t, results[0], "not valid JSON")
		require.NoError(t, results[1])
		assert.Equal(t, domain.RunStateRunning, runState(t, ctx, q, bad.ID))
		assert.Equal(t, domain.RunStateCompleted, runState(t, ctx, q, good.ID))
	})

	t.Run("RUNS-092 a refused row fails alone and the rest of the batch moves", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-batch-refused")
		good, goodClaim := batchRun(t, ctx, q, project)
		left, leftClaim := batchRun(t, ctx, q, project)
		require.NoError(t, q.UpdateRunStatus(ctx, left.ID, domain.RunStateRunning, domain.RunStateCanceled, nil))
		lost, lostClaim := batchRun(t, ctx, q, project)
		require.NoError(t, q.UpdateRunStatus(ctx, lost.ID, domain.RunStateRunning, domain.RunStateQueued, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, lost.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		missing := &domain.JobRun{ID: newID()}

		results, err := q.MoveRuns(ctx, []store.RunMove{
			completion(left, leftClaim),
			completion(good, goodClaim),
			completion(lost, lostClaim),
			completion(missing, 1),
		})
		require.NoError(t, err)
		require.Len(t, results, 4)

		require.ErrorIs(t, results[0], store.ErrRunConflict)
		require.NoError(t, results[1])
		require.ErrorIs(t, results[2], store.ErrRunConflict, "a stale claim generation never moves a row")
		require.ErrorIs(t, results[3], store.ErrRunNotFound)
		assert.Equal(t, domain.RunStateCanceled, runState(t, ctx, q, left.ID))
		assert.Equal(t, domain.RunStateCompleted, runState(t, ctx, q, good.ID))
		assert.Equal(t, domain.RunStateRunning, runState(t, ctx, q, lost.ID))
	})

	t.Run("RUNS-092 an illegal move or value fails its row only", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-batch-illegal")
		a, aClaim := batchRun(t, ctx, q, project)
		b, bClaim := batchRun(t, ctx, q, project)
		c, cClaim := batchRun(t, ctx, q, project)
		illegal := completion(a, aClaim)
		illegal.From, illegal.To = domain.RunStateCompleted, domain.RunStateRunning
		twice := completion(b, bClaim)
		twice.Fields.ResultRef = &domain.ValueRef{}

		results, err := q.MoveRuns(ctx, []store.RunMove{illegal, twice, completion(c, cClaim)})
		require.NoError(t, err)

		require.Error(t, results[0])
		require.ErrorContains(t, results[1], "a result and a reference to one")
		require.NoError(t, results[2])
		assert.Equal(t, domain.RunStateRunning, runState(t, ctx, q, a.ID))
		assert.Equal(t, domain.RunStateRunning, runState(t, ctx, q, b.ID))
		assert.Equal(t, domain.RunStateCompleted, runState(t, ctx, q, c.ID))
	})

	t.Run("WRK-192 the task of an answer closes with the move of its run and with no other", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-batch-task")
		require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{
			ID: "w", ProjectID: project, QueueName: "default", Hostname: "h", Version: "1", Status: domain.WorkerStatusActive,
		}))
		answeredTask := func(run *domain.JobRun) string {
			id := newID()
			require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
				ID: id, WorkerID: "w", RunID: run.ID, ProjectID: project, Attempt: 1, Status: domain.WorkerTaskStatusResultReceived,
			}))
			return id
		}
		task := func(id string) *domain.WorkerTask {
			got, err := q.GetWorkerTask(ctx, id)
			require.NoError(t, err)
			return got
		}
		answering := func(run *domain.JobRun, claim int64, taskID string, status domain.WorkerTaskStatus) store.RunMove {
			move := completion(run, claim)
			move.Task = &store.AnsweredTask{ID: taskID, Status: status}
			return move
		}
		won, wonClaim := batchRun(t, ctx, q, project)
		lost, lostClaim := batchRun(t, ctx, q, project)
		other, otherClaim := batchRun(t, ctx, q, project)
		bad, badClaim := batchRun(t, ctx, q, project)
		wonTask, lostTask, otherTask, badTask := answeredTask(won), answeredTask(lost), answeredTask(other), answeredTask(bad)

		results, err := q.MoveRuns(ctx, []store.RunMove{
			answering(won, wonClaim, wonTask, domain.WorkerTaskStatusCompleted),
			answering(lost, lostClaim-1, lostTask, domain.WorkerTaskStatusCompleted),
			answering(other, otherClaim, lostTask, domain.WorkerTaskStatusFailed),
			answering(bad, badClaim, badTask, domain.WorkerTaskStatusAccepted),
		})
		require.NoError(t, err)

		require.NoError(t, results[0])
		assert.Equal(t, domain.WorkerTaskStatusCompleted, task(wonTask).Status)
		assert.NotNil(t, task(wonTask).FinishedAt)
		require.ErrorIs(t, results[1], store.ErrRunConflict)
		require.NoError(t, results[2])
		assert.Equal(t, domain.WorkerTaskStatusResultReceived, task(lostTask).Status, "a refused answer leaves its task, and no other run closes it")
		assert.Equal(t, domain.WorkerTaskStatusResultReceived, task(otherTask).Status)
		require.ErrorContains(t, results[3], "does not close it")
		assert.Equal(t, domain.RunStateRunning, runState(t, ctx, q, bad.ID))

		// The answer to the first try of a write was lost, or another mover ended the run under the same claim.
		results, err = q.MoveRuns(ctx, []store.RunMove{
			answering(won, wonClaim, wonTask, domain.WorkerTaskStatusCompleted),
			answering(other, otherClaim, otherTask, domain.WorkerTaskStatusCompleted),
		})
		require.NoError(t, err)
		require.NoError(t, results[0])
		require.NoError(t, results[1])
		assert.Equal(t, domain.WorkerTaskStatusCompleted, task(wonTask).Status)
		assert.Equal(t, domain.WorkerTaskStatusCompleted, task(otherTask).Status, "a repeated move closes a task that is still open")
	})

	t.Run("RUNS-092 two moves of one run apply in order and the second is judged against the first", func(t *testing.T) {
		mustClean(t, ctx)
		run, claim := batchRun(t, ctx, q, testutil.ID("project-batch-twice"))
		second := completion(run, claim)
		second.To = domain.RunStateFailed
		second.Fields = store.RunFields{Error: store.WriteValue("late"), FailureReason: domain.FailureReasonCrash}

		results, err := q.MoveRuns(ctx, []store.RunMove{completion(run, claim), second})
		require.NoError(t, err)

		require.NoError(t, results[0])
		require.ErrorIs(t, results[1], store.ErrRunConflict)
		assert.Equal(t, domain.RunStateCompleted, runState(t, ctx, q, run.ID))
	})

	t.Run("EVT-136 the delivery commits with the move and only for a row that moved", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-batch-delivery")
		moved, movedClaim := batchRun(t, ctx, q, project)
		lost, lostClaim := batchRun(t, ctx, q, project)
		require.NoError(t, q.UpdateRunStatus(ctx, lost.ID, domain.RunStateRunning, domain.RunStateQueued, nil))
		first, second := completion(moved, movedClaim), completion(lost, lostClaim)
		first.ClosedCircuit = "endpoint:moved"
		second.ClosedCircuit = "endpoint:lost"
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO endpoint_circuit_state (endpoint_url, state, consecutive_failures, opened_at, half_open_until)
			SELECT url, 'open', 5, now(), now() + interval '1 minute'
			FROM unnest(ARRAY['endpoint:moved', 'endpoint:lost']) AS url`)
		require.NoError(t, err)

		results, err := q.MoveRuns(ctx, []store.RunMove{first, second})
		require.NoError(t, err)
		require.NoError(t, results[0])
		require.ErrorIs(t, results[1], store.ErrRunConflict)

		assert.Equal(t, 1, deliveryCount(t, ctx, moved.ID))
		assert.Zero(t, deliveryCount(t, ctx, lost.ID))
		var url, eventType, projectID, status string
		var due, created bool
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT webhook_url, event_type, project_id::text, status,
			       next_retry_at <= now(),
			       created_at = (SELECT max(o.created_at) FROM event_outbox o WHERE o.aggregate_id = $1)
			FROM webhook_deliveries WHERE run_id = $1::uuid`, moved.ID).
			Scan(&url, &eventType, &projectID, &status, &due, &created))
		assert.Equal(t, "https://example.com/job-callback", url)
		assert.Equal(t, "run.completed", eventType)
		assert.Equal(t, project, projectID)
		assert.Equal(t, domain.WebhookStatusPending, status)
		assert.True(t, due)
		assert.True(t, created, "the delivery and the outbox event carry one transaction time")
		var closed []string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT array_agg(endpoint_url) FROM endpoint_circuit_state
			WHERE state = 'closed' AND consecutive_failures = 0 AND half_open_until IS NULL`).Scan(&closed))
		assert.Equal(t, []string{"endpoint:moved"}, closed, "only the move that happened closes its circuit")
	})

	t.Run("PERF-12 a success writes no row for a circuit that is closed or missing", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-batch-closed-circuit")
		run, claim := batchRun(t, ctx, q, project)
		other, otherClaim := batchRun(t, ctx, q, project)
		first, second := completion(run, claim), completion(other, otherClaim)
		first.ClosedCircuit = "endpoint:closed"
		second.ClosedCircuit = "endpoint:missing"
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO endpoint_circuit_state (endpoint_url, updated_at) VALUES ('endpoint:closed', now() - interval '1 hour')`)
		require.NoError(t, err)

		results, err := q.MoveRuns(ctx, []store.RunMove{first, second})
		require.NoError(t, err)
		require.NoError(t, results[0])
		require.NoError(t, results[1])

		var urls []string
		var updatedAgo time.Duration
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT array_agg(endpoint_url), max(now() - updated_at) FROM endpoint_circuit_state`).Scan(&urls, &updatedAgo))
		assert.Equal(t, []string{"endpoint:closed"}, urls, "a missing circuit is not created")
		assert.Greater(t, updatedAgo, 50*time.Minute, "a closed circuit is not rewritten")
	})

	t.Run("EVT-136 a completion reported again writes its delivery once", func(t *testing.T) {
		mustClean(t, ctx)
		run, claim := batchRun(t, ctx, q, testutil.ID("project-batch-repeat"))
		move := completion(run, claim)

		for range 3 {
			results, err := q.MoveRuns(ctx, []store.RunMove{move})
			require.NoError(t, err)
			require.NoError(t, results[0])
		}
		assert.Equal(t, 1, deliveryCount(t, ctx, run.ID))
	})

	t.Run("EVT-136 an SDK complete writes the delivery and the executor's completion after it no second one", func(t *testing.T) {
		mustClean(t, ctx)
		run, claim := batchRun(t, ctx, q, testutil.ID("project-batch-sdk"))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
		move := completion(run, claim)

		results, err := q.MoveRuns(ctx, []store.RunMove{move})
		require.NoError(t, err)
		require.NoError(t, results[0])
		assert.Equal(t, 1, deliveryCount(t, ctx, run.ID))
	})

	t.Run("RUNS-268 a heartbeat newer than the one the mover saw refuses its row only", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-batch-silence")
		silent, silentClaim := batchRun(t, ctx, q, project)
		alive, aliveClaim := batchRun(t, ctx, q, project)
		beat := func(id string) *time.Time {
			var at time.Time
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`UPDATE run_attempts SET heartbeat_at = now() - interval '10 minutes'
				 WHERE run_id = $1 AND outcome IS NULL RETURNING heartbeat_at`, id).Scan(&at))
			return &at
		}
		silentBeat, aliveBeat := beat(silent.ID), beat(alive.ID)
		require.NoError(t, q.UpdateHeartbeat(ctx, alive.ID))
		requeue := func(run *domain.JobRun, claim int64, last *time.Time) store.RunMove {
			return store.RunMove{
				RunID:   run.ID,
				From:    domain.RunStateRunning,
				To:      domain.RunStateQueued,
				Claim:   claim,
				Silence: &store.RunSilence{LastBeat: last},
				Fields: store.RunFields{
					Attempt:     store.WriteValue(2),
					StartedAt:   store.ClearTime(),
					FinishedAt:  store.ClearTime(),
					NextRetryAt: store.WriteTime(time.Now().Add(time.Minute)),
					Error:       store.WriteValue("heartbeat lost; retry scheduled"),
				},
			}
		}

		results, err := q.MoveRuns(ctx, []store.RunMove{
			requeue(silent, silentClaim, silentBeat),
			requeue(alive, aliveClaim, aliveBeat),
		})
		require.NoError(t, err)

		require.NoError(t, results[0])
		require.ErrorIs(t, results[1], store.ErrRunConflict)
		assert.Equal(t, domain.RunStateQueued, runState(t, ctx, q, silent.ID))
		assert.Equal(t, domain.RunStateRunning, runState(t, ctx, q, alive.ID))
	})

	t.Run("a batch that moves every row is one round trip", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-batch-trips")
		moves := make([]store.RunMove, 0, 20)
		for range 20 {
			run, claim := batchRun(t, ctx, q, project)
			move := completion(run, claim)
			move.ClosedCircuit = "endpoint:shared"
			moves = append(moves, move)
		}
		counter := &testutil.RoundTrips{}
		pool, err := testDB.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)

		results, err := store.New(pool).MoveRuns(ctx, moves)
		require.NoError(t, err)
		for _, result := range results {
			require.NoError(t, result)
		}
		assert.EqualValues(t, 1, counter.Count())
	})
}

// A batch move must leave the rows a single move leaves, for every move its callers make.
func TestMoveRunsMatchesUpdateRunStatus(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	at := time.Now().UTC().Truncate(time.Microsecond)
	trace := &domain.ExecutionTrace{QueueWaitMs: 5, TotalMs: 9}

	tests := []struct {
		name   string
		to     domain.RunStateName
		fields store.RunFields
	}{
		{name: "RUNS-070 completed", to: domain.RunStateCompleted, fields: store.RunFields{FinishedAt: store.WriteTime(at), Result: store.WriteValue(json.RawMessage(`{"a":1}`)), DispatchTrace: trace}},
		{name: "RUNS-070 completed with an empty result", to: domain.RunStateCompleted, fields: store.RunFields{Result: store.WriteValue(json.RawMessage(nil)), Error: store.WriteValue("")}},
		{name: "RUNS-071 failed", to: domain.RunStateFailed, fields: store.RunFields{FinishedAt: store.WriteTime(at), Error: store.WriteValue("boom"), FailureReason: domain.FailureReasonCrash}},
		{name: "RUNS-074 dead letter", to: domain.RunStateDeadLetter, fields: store.RunFields{Error: store.WriteValue("heartbeat lost"), FailureReason: domain.FailureReasonCrash}},
		{name: "RUNS-072 timed out", to: domain.RunStateTimedOut, fields: store.RunFields{FinishedAt: store.WriteTime(at), NextRetryAt: store.ClearTime(), Error: store.WriteValue("run timeout exceeded")}},
		{name: "RUNS-075 requeued", to: domain.RunStateQueued, fields: store.RunFields{Attempt: store.WriteValue(2), StartedAt: store.ClearTime(), FinishedAt: store.ClearTime(), NextRetryAt: store.WriteTime(at), Error: store.WriteValue("retry")}},
		{name: "RUNS-107 requeued with the first start", to: domain.RunStateQueued, fields: store.RunFields{Attempt: store.WriteValue(2), StartedAt: store.ClearTime(), FinishedAt: store.ClearTime(), NextRetryAt: store.WriteTime(at), Error: store.WriteValue("retry"), RetryingSince: store.WriteTime(at)}},
		{name: "RUNS-115 failed with a declared error", to: domain.RunStateFailed, fields: store.RunFields{FinishedAt: store.WriteTime(at), Error: store.WriteValue("card_declined"), FailureReason: domain.FailureReasonNonRetryable, DeclaredError: &domain.DeclaredError{Type: "card_declined", Retry: new(false), Data: json.RawMessage(`{"code":51}`)}}},
	}
	// Everything a move writes, without ids and without the times the database sets itself.
	const snapshot = `
		SELECT jsonb_build_object(
			'run', (SELECT to_jsonb(r) - ARRAY['id','created_at','updated_at','queued_at','started_at','deadline_at','scheduled_at','next_retry_at','root_run_id','definition_id','version_id','project_id','environment_id']
			               - CASE WHEN $2::boolean THEN ARRAY[]::text[] ELSE ARRAY['finished_at'] END FROM runs r WHERE r.id = $1::uuid),
			'started', (SELECT r.started_at IS NOT NULL FROM runs r WHERE r.id = $1::uuid),
			'retry_set', (SELECT r.next_retry_at IS NOT NULL FROM runs r WHERE r.id = $1::uuid),
			'finished', (SELECT r.finished_at IS NOT NULL FROM runs r WHERE r.id = $1::uuid),
			'attempts', (SELECT jsonb_agg(jsonb_build_object('n', a.attempt_number, 'outcome', a.outcome, 'error', a.error, 'leased', a.lease_duration IS NOT NULL) ORDER BY a.attempt_number)
			             FROM run_attempts a WHERE a.run_id = $1::uuid),
			'slots', (SELECT count(*) FROM run_slots s WHERE s.run_id = $1::uuid),
			'events', (SELECT jsonb_agg(e.data - 'next_retry_at' ORDER BY e.data->>'to') FROM run_events e WHERE e.run_id = $1::uuid),
			'outbox', (SELECT jsonb_agg(jsonb_build_object('topic', o.topic, 'state', o.payload->>'state', 'attempt', o.payload->'attempt') ORDER BY o.payload->>'state')
			           FROM event_outbox o WHERE o.aggregate_id = $1::text))::text`

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mustClean(t, ctx)
			project := testutil.ID("project-batch-parity")
			single, _ := batchRun(t, ctx, q, project)
			batched, claim := batchRun(t, ctx, q, project)

			require.NoError(t, q.UpdateRunStatus(ctx, single.ID, domain.RunStateRunning, tt.to, tt.fields.Map()))
			results, err := q.MoveRuns(ctx, []store.RunMove{{
				RunID: batched.ID, From: domain.RunStateRunning, To: tt.to, Fields: tt.fields, Claim: claim,
			}})
			require.NoError(t, err)
			require.NoError(t, results[0])

			finishedAt, _ := tt.fields.FinishedAt.Get()
			callerSetFinish := finishedAt != nil
			var want, got string
			require.NoError(t, testDB.Pool.QueryRow(ctx, snapshot, single.ID, callerSetFinish).Scan(&want))
			require.NoError(t, testDB.Pool.QueryRow(ctx, snapshot, batched.ID, callerSetFinish).Scan(&got))
			assert.JSONEq(t, want, got)
		})
	}
}

// A heartbeat commits between the moment a batch move takes its snapshot and the moment it writes
// the attempts, which makes Postgres recheck each attempt row against the moved runs.
func TestMoveRunsClosesAttemptsAHeartbeatRewrote(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	q := mustStore(t)

	t.Run("DUR-062 every run a batch move ends has its attempt closed", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-batch-heartbeat")
		var ids []string
		var moves []store.RunMove
		for range 5 {
			run, claim := batchRun(t, ctx, q, project)
			ids = append(ids, run.ID)
			moves = append(moves, completion(run, claim))
		}

		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(context.WithoutCancel(ctx)) }()
		_, err = holder.Exec(ctx, `SELECT id FROM runs WHERE id = ANY($1::uuid[]) FOR NO KEY UPDATE`, ids)
		require.NoError(t, err)

		wg := tasks.New(t)
		var results []error
		var moveErr error
		wg.Go(func() { results, moveErr = q.MoveRuns(ctx, moves) })
		waitForLockWait(t, ctx)

		require.NoError(t, q.BatchUpdateHeartbeat(ctx, ids))
		require.NoError(t, holder.Rollback(ctx))
		wg.Wait()
		require.NoError(t, moveErr)
		for _, result := range results {
			require.NoError(t, result)
		}

		var open int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM run_attempts WHERE run_id = ANY($1::uuid[]) AND outcome IS NULL`, ids).Scan(&open))
		assert.Zero(t, open, "attempts left open on completed runs")
	})
}
