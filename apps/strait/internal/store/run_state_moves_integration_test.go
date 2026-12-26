//go:build integration

package store_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

type stateMove struct{ from, to domain.RunStateName }

// pathTo are the moves that take a queued run to each state. A scheduled run is
// created as one, since no move leads back to it.
var pathTo = map[domain.RunStateName][]domain.RunStateName{
	domain.RunStateQueued:     nil,
	domain.RunStateRunning:    {domain.RunStateRunning},
	domain.RunStateWaiting:    {domain.RunStateRunning, domain.RunStateWaiting},
	domain.RunStatePaused:     {domain.RunStateRunning, domain.RunStatePaused},
	domain.RunStateCompleted:  {domain.RunStateRunning, domain.RunStateCompleted},
	domain.RunStateFailed:     {domain.RunStateRunning, domain.RunStateFailed},
	domain.RunStateTimedOut:   {domain.RunStateRunning, domain.RunStateTimedOut},
	domain.RunStateExpired:    {domain.RunStateExpired},
	domain.RunStateCanceled:   {domain.RunStateCanceled},
	domain.RunStateDeadLetter: {domain.RunStateRunning, domain.RunStateDeadLetter},
}

// moveFields is what a move into to has to carry.
func moveFields(to domain.RunStateName) map[string]any {
	if to == domain.RunStateFailed || to == domain.RunStateDeadLetter {
		return map[string]any{"failure_reason": domain.FailureReasonJobError}
	}
	return nil
}

// runInState stores a run of job and moves it to state.
func runInState(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job, state domain.RunStateName) *domain.JobRun {
	t.Helper()
	run := baseRun(job, newID())
	if state == domain.RunStateScheduled {
		at := time.Now().Add(time.Hour)
		run.Status, run.ScheduledAt = domain.RunStateScheduled, &at
		require.NoError(t, q.CreateRun(ctx, run))
		return run
	}
	require.NoError(t, q.CreateRun(ctx, run))
	path, ok := pathTo[state]
	require.True(t, ok, "no path to %s", state)
	from := domain.RunStateQueued
	for _, to := range path {
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, from, to, moveFields(to)))
		from = to
	}
	return run
}

// storedRun is the part of a run row a move may write.
type storedRun struct {
	State                                domain.RunStateName
	Scheduled, Queued, Started, Finished *time.Time
	Created, Updated                     time.Time
	Xact                                 string
}

func readStoredRun(t *testing.T, ctx context.Context, runID string) storedRun {
	t.Helper()
	var r storedRun
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT state, scheduled_at, queued_at, started_at, finished_at, created_at, updated_at, xmin::text
		FROM runs WHERE id = $1`, runID).
		Scan(&r.State, &r.Scheduled, &r.Queued, &r.Started, &r.Finished, &r.Created, &r.Updated, &r.Xact))
	return r
}

type storedEvent struct {
	Seq                        int64
	Topic, State, From, Xact   string
	Created                    time.Time
	PayloadStarted, PayloadEnd *time.Time
}

// outboxAfter returns the outbox rows of the run written after seq.
func outboxAfter(t *testing.T, ctx context.Context, runID string, seq int64) []storedEvent {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, `
		SELECT seq, topic, payload->>'state', COALESCE(payload->>'from_state', ''), xmin::text, created_at,
		       (payload->>'started_at')::timestamptz, (payload->>'finished_at')::timestamptz
		FROM event_outbox
		WHERE aggregate_type = 'run' AND aggregate_id = $1 AND seq > $2
		ORDER BY seq`, runID, seq)
	require.NoError(t, err)
	events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[storedEvent])
	require.NoError(t, err)
	return events
}

func assertSameTime(t *testing.T, want, got *time.Time, column string) {
	t.Helper()
	if want == nil {
		assert.Nil(t, got, column)
		return
	}
	if assert.NotNil(t, got, column) {
		assert.True(t, want.Equal(*got), "%s: want %s, got %s", column, want, got)
	}
}

func TestRunStateMovesStored(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	moves := []struct {
		rows     string
		from, to domain.RunStateName
	}{
		{"RUNS-062", domain.RunStateScheduled, domain.RunStateQueued},
		{"RUNS-063", domain.RunStateScheduled, domain.RunStateCanceled},
		{"RUNS-064", domain.RunStateScheduled, domain.RunStateExpired},
		{"RUNS-065", domain.RunStateQueued, domain.RunStateRunning},
		{"RUNS-066", domain.RunStateQueued, domain.RunStateCanceled},
		{"RUNS-067", domain.RunStateQueued, domain.RunStateExpired},
		{"PIPE-280", domain.RunStateQueued, domain.RunStatePaused},
		{"RUNS-068", domain.RunStateRunning, domain.RunStateWaiting},
		{"RUNS-069", domain.RunStateRunning, domain.RunStatePaused},
		{"RUNS-070", domain.RunStateRunning, domain.RunStateCompleted},
		{"RUNS-071", domain.RunStateRunning, domain.RunStateFailed},
		{"RUNS-072", domain.RunStateRunning, domain.RunStateTimedOut},
		{"RUNS-073", domain.RunStateRunning, domain.RunStateCanceled},
		{"RUNS-074", domain.RunStateRunning, domain.RunStateDeadLetter},
		{"RUNS-075", domain.RunStateRunning, domain.RunStateQueued},
		{"RUNS-076", domain.RunStateWaiting, domain.RunStateRunning},
		{"RUNS-077", domain.RunStateWaiting, domain.RunStateTimedOut},
		{"RUNS-078", domain.RunStateWaiting, domain.RunStateCanceled},
		{"RUNS-079", domain.RunStatePaused, domain.RunStateQueued},
		{"RUNS-080", domain.RunStatePaused, domain.RunStateCanceled},
		{"DOM-055", domain.RunStateWaiting, domain.RunStateQueued},
		{"RUNS-129", domain.RunStateQueued, domain.RunStateTimedOut},
		{"RUNS-129", domain.RunStatePaused, domain.RunStateTimedOut},
	}

	listed := make([]stateMove, 0, len(moves))
	for _, m := range moves {
		listed = append(listed, stateMove{m.from, m.to})
	}
	var legal []stateMove
	for _, from := range domain.RunStates() {
		for _, to := range domain.NextRunStates(from) {
			legal = append(legal, stateMove{from, to})
		}
	}
	require.ElementsMatch(t, legal, listed, "every legal move needs a case here")

	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-run-state-moves"))

	for _, m := range moves {
		t.Run(m.rows+" "+string(m.from)+" to "+string(m.to), func(t *testing.T) {
			run := runInState(t, ctx, q, job, m.from)
			before := readStoredRun(t, ctx, run.ID)
			require.Equal(t, m.from, before.State)
			earlier := outboxAfter(t, ctx, run.ID, 0)
			require.NotEmpty(t, earlier)

			require.NoError(t, q.UpdateRunStatus(ctx, run.ID, m.from, m.to, moveFields(m.to)))

			after := readStoredRun(t, ctx, run.ID)
			events := outboxAfter(t, ctx, run.ID, earlier[len(earlier)-1].Seq)
			require.Len(t, events, 1, "exactly one outbox row for the move")
			event := events[0]
			assert.Equal(t, "run.state_changed", event.Topic)
			assert.Equal(t, string(m.to), event.State)
			assert.Equal(t, string(m.from), event.From)
			assert.Equal(t, after.Xact, event.Xact, "the run and its event are written by one transaction")

			// now() is the start of the move's transaction, which stamps the
			// event and every time column the move sets.
			moved := &event.Created
			assert.Equal(t, m.to, after.State)

			queued, started := before.Queued, before.Started
			if m.to == domain.RunStateQueued {
				queued = moved
			}
			if m.to == domain.RunStateRunning && started == nil {
				started = moved
			}
			var finished *time.Time
			if m.to.IsFinal() {
				finished = moved
			}
			assertSameTime(t, queued, after.Queued, "queued_at")
			assertSameTime(t, started, after.Started, "started_at")
			assertSameTime(t, finished, after.Finished, "finished_at")
			assertSameTime(t, before.Scheduled, after.Scheduled, "scheduled_at")
			assertSameTime(t, &before.Created, &after.Created, "created_at")
			assert.True(t, after.Updated.After(before.Updated), "updated_at")
			assertSameTime(t, after.Started, event.PayloadStarted, "event started_at")
			assertSameTime(t, after.Finished, event.PayloadEnd, "event finished_at")
		})
	}
}

// runWrites is every row a move of one run writes, with the versions of the run
// and attempt rows, so a rewrite of equal values shows up too.
type runWrites struct {
	Run, Attempts  string
	Outbox, Events int
}

func readRunWrites(t *testing.T, ctx context.Context, runID string) runWrites {
	t.Helper()
	var w runWrites
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT r.xmin::text || ' ' || to_jsonb(r)::text,
		       (SELECT COALESCE(string_agg(a.xmin::text || ' ' || to_jsonb(a)::text, ',' ORDER BY a.id), '')
		        FROM run_attempts a WHERE a.run_id = r.id),
		       (SELECT count(*) FROM event_outbox o WHERE o.aggregate_type = 'run' AND o.aggregate_id = r.id::text),
		       (SELECT count(*) FROM run_events e WHERE e.run_id = r.id)
		FROM runs r WHERE r.id = $1`, runID).Scan(&w.Run, &w.Attempts, &w.Outbox, &w.Events))
	return w
}

func TestFinalRunStatesStoredNeverMove(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	finals := []struct {
		rows  string
		state domain.RunStateName
	}{
		{"RUNS-081", domain.RunStateCompleted},
		{"RUNS-082", domain.RunStateFailed},
		{"RUNS-083", domain.RunStateTimedOut},
		{"RUNS-084", domain.RunStateExpired},
		{"RUNS-085", domain.RunStateCanceled},
		{"RUNS-086", domain.RunStateDeadLetter},
	}
	listed := make([]domain.RunStateName, 0, len(finals))
	for _, f := range finals {
		listed = append(listed, f.state)
	}
	require.ElementsMatch(t, domain.FinalRunStates(), listed, "every final state needs a case here")

	for _, final := range finals {
		t.Run(final.rows+" "+string(final.state), func(t *testing.T) {
			mustClean(t, ctx)
			job := mustCreateJob(t, ctx, q, testutil.ID("project-final-states"))
			run := runInState(t, ctx, q, job, final.state)
			before := readRunWrites(t, ctx, run.ID)

			for _, to := range domain.RunStates() {
				var invalid *domain.InvalidTransitionError
				err := q.UpdateRunStatus(ctx, run.ID, final.state, to, moveFields(to))
				require.ErrorAs(t, err, &invalid, "%s to %s", final.state, to)
				err = q.UpdateRunStatusForActiveRun(ctx, run.ID, final.state, to, moveFields(to), run.Attempt)
				require.ErrorAs(t, err, &invalid, "%s to %s for the attempt", final.state, to)

				// A writer that read the run before it ended names a legal move,
				// so only the compare-and-set can refuse it.
				for _, from := range domain.RunStates() {
					if !slices.Contains(domain.NextRunStates(from), to) {
						continue
					}
					err := q.UpdateRunStatus(ctx, run.ID, from, to, moveFields(to))
					if to == final.state {
						require.NoError(t, err, "a repeat of the move that ended the run succeeds")
						continue
					}
					require.ErrorIs(t, err, store.ErrRunConflict, "stale %s to %s", from, to)
				}
			}

			// The writers that pick their own runs leave a finished one alone.
			require.ErrorIs(t, q.SnoozeRunWithLock(ctx, run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil),
				store.ErrRunConflict)
			require.ErrorIs(t, q.RescheduleRun(ctx, scopedProject(job.ProjectID), run.ID, time.Now().Add(time.Hour), nil),
				store.ErrRunNotFound)
			bulk, err := q.BulkCancelRuns(ctx, []string{run.ID}, time.Now(), "stop")
			require.NoError(t, err)
			assert.Empty(t, bulk)
			canceled, err := q.CancelActiveRunsForJob(ctx, job.ID, "stop")
			require.NoError(t, err)
			assert.Empty(t, canceled)
			activated, err := q.ActivateDueRuns(ctx, 100)
			require.NoError(t, err)
			assert.Zero(t, activated)

			assert.Equal(t, before, readRunWrites(t, ctx, run.ID), "the row is unchanged and nothing was written")
		})
	}
}
