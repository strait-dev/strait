//go:build integration

package queue_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A parked run is one whose job had no room for it: its ready event is acked and
// the run is recorded in run_parked until room appears.

func (s *limitedRunSet) enqueueWithPriority(t *testing.T, priority int) string {
	t.Helper()
	run := &domain.JobRun{ID: newID(), JobID: s.job.ID, ProjectID: s.job.ProjectID, Priority: priority}
	require.NoError(t, s.q.Enqueue(s.ctx, run))
	return run.ID
}

// claimAll polls until nothing more comes, so a run whose event is one batch
// behind is claimed too.
func (s *limitedRunSet) claimAll(t *testing.T) []domain.JobRun {
	t.Helper()
	claimed := make([]domain.JobRun, 0, 4*100)
	for range 4 {
		claimed = append(claimed, s.claim(t, 100)...)
	}
	return claimed
}

// parkedRuns returns the job's runs waiting for room, and those released to be
// claimed again.
func (s *limitedRunSet) parkedRuns(t *testing.T) (waiting, released []string) {
	t.Helper()
	rows, err := testDB.Pool.Query(s.ctx, `
		SELECT run_id::text, released_at IS NOT NULL FROM run_parked
		WHERE definition_id = $1 ORDER BY run_created_at, run_id`, s.job.ID)
	require.NoError(t, err)
	var id string
	var isReleased bool
	_, err = pgx.ForEachRow(rows, []any{&id, &isReleased}, func() error {
		if isReleased {
			released = append(released, id)
			return nil
		}
		waiting = append(waiting, id)
		return nil
	})
	require.NoError(t, err)
	return waiting, released
}

func returnedEvents(t *testing.T, ctx context.Context) (n int) {
	t.Helper()
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pgque.retry_queue`).Scan(&n))
	return n
}

// reconcileAged ages every ready marker past the reconciler's threshold and
// reports how many runs it sends a ready event for.
func (s *limitedRunSet) reconcileAged(t *testing.T) int64 {
	t.Helper()
	_, err := testDB.Pool.Exec(s.ctx, `UPDATE strait_pgque_ready_events SET emitted_at = emitted_at - interval '1 minute'`)
	require.NoError(t, err)
	sent, err := s.q.ReconcileReadyRuns(s.ctx, 100)
	require.NoError(t, err)
	return sent
}

func claimedIDs(runs []domain.JobRun) []string {
	ids := make([]string, 0, len(runs))
	for _, run := range runs {
		ids = append(ids, run.ID)
	}
	return ids
}

// parkBehindOneSlot fills a job's only slot and parks one run per priority.
func parkBehindOneSlot(t *testing.T, scenario string, priorities ...int) (set *limitedRunSet, running string, parked []string) {
	t.Helper()
	set = newLimitedRunSet(t, testutil.ID(scenario))
	set.setLimits(t, 1, 0)
	running = set.enqueueWithPriority(t, 100)
	require.Equal(t, []string{running}, claimedIDs(set.claimAll(t)))
	for _, priority := range priorities {
		parked = append(parked, set.enqueueWithPriority(t, priority))
	}
	require.Empty(t, set.claimAll(t))
	return set, running, parked
}

func TestRunsParkedBehindAConcurrencyLimit(t *testing.T) {
	t.Run("DB-050 a parked run carries the run's environment", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("parked-environment"))
		environmentID := newID()
		_, err := testDB.Pool.Exec(set.ctx,
			`INSERT INTO environments (id, project_id, name, slug) VALUES ($1, $2, 'staging', 'staging')`,
			environmentID, set.job.ProjectID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(set.ctx, `UPDATE jobs SET environment_id = $2 WHERE id = $1`, set.job.ID, environmentID)
		require.NoError(t, err)
		set.setLimits(t, 1, 0)
		set.enqueueWithPriority(t, 100)
		require.Len(t, set.claimAll(t), 1)
		parked := set.enqueueWithPriority(t, 1)
		require.Empty(t, set.claimAll(t))

		var stamped string
		require.NoError(t, testDB.Pool.QueryRow(set.ctx,
			`SELECT environment_id::text FROM run_parked WHERE run_id = $1`, parked).Scan(&stamped))
		assert.Equal(t, environmentID, stamped)
	})

	t.Run("RUNS-185 runs over the limit are parked, with no ready event left to redeliver", func(t *testing.T) {
		set, _, parked := parkBehindOneSlot(t, "parked-185", 1, 1, 1, 1)

		waiting, released := set.parkedRuns(t)
		assert.ElementsMatch(t, parked, waiting)
		assert.Empty(t, released)
		assert.Zero(t, returnedEvents(t, set.ctx), "a parked run's event is acked, not returned")
		assert.Zero(t, set.reconcileAged(t), "the reconciler leaves parked runs alone")
		assert.Empty(t, set.claimAll(t))
	})

	t.Run("RUNS-185 each finished run releases the next one, highest priority first", func(t *testing.T) {
		set, running, parked := parkBehindOneSlot(t, "parked-185-order", 1, 5, 3)
		order := []string{parked[1], parked[2], parked[0]}

		for i, next := range order {
			set.finish(t, running)
			_, released := set.parkedRuns(t)
			require.Equal(t, []string{next}, released, "one slot freed releases one run")
			require.Equal(t, []string{next}, claimedIDs(set.claimAll(t)), "no reconciler pass is needed")
			require.Equal(t, 1, set.active(t))
			waiting, released := set.parkedRuns(t)
			assert.Len(t, waiting, len(order)-i-1)
			assert.Empty(t, released, "a claim removes the parked row")
			running = next
		}
	})

	t.Run("RUNS-186 a freed key releases a run of that key only", func(t *testing.T) {
		set := newLimitedRunSet(t, testutil.ID("parked-186"))
		set.setLimits(t, 0, 1)
		first := []string{set.enqueue(t, "a"), set.enqueue(t, "b")}
		require.ElementsMatch(t, first, claimedIDs(set.claimAll(t)))
		a2, b2 := set.enqueue(t, "a"), set.enqueue(t, "b")
		set.enqueue(t, "a")
		require.Empty(t, set.claimAll(t))
		waiting, _ := set.parkedRuns(t)
		require.Len(t, waiting, 3)

		set.finish(t, first[1])
		_, released := set.parkedRuns(t)
		assert.Equal(t, []string{b2}, released)
		assert.Equal(t, []string{b2}, claimedIDs(set.claimAll(t)))

		set.finish(t, first[0])
		assert.Equal(t, []string{a2}, claimedIDs(set.claimAll(t)))
	})

	t.Run("RUNS-187 raising the limit releases as many runs as it makes room for, and removing it releases the rest", func(t *testing.T) {
		set, _, parked := parkBehindOneSlot(t, "parked-187", 1, 1, 1, 1)

		set.setLimits(t, 3, 0)
		assert.Equal(t, parked[:2], claimedIDs(set.claimAll(t)))
		assert.Equal(t, 3, set.active(t))

		set.setLimits(t, 0, 0)
		assert.ElementsMatch(t, parked[2:], claimedIDs(set.claimAll(t)))
		waiting, released := set.parkedRuns(t)
		assert.Empty(t, waiting)
		assert.Empty(t, released)
	})

	t.Run("RUNS-187 a released run keeps its room until it is claimed, so a slot is never given twice", func(t *testing.T) {
		set, running, parked := parkBehindOneSlot(t, "parked-187-once", 1, 1, 1)

		set.finish(t, running)
		require.NoError(t, set.st.PauseJob(set.ctx, testutil.AccessProjectScope(set.job.ProjectID), set.job.ID, "test"))
		require.NoError(t, set.st.ResumeJob(set.ctx, testutil.AccessProjectScope(set.job.ProjectID), set.job.ID))
		swept, err := set.q.ReleaseParkedRuns(set.ctx, 100)
		require.NoError(t, err)
		assert.Zero(t, swept)

		_, released := set.parkedRuns(t)
		assert.Equal(t, parked[:1], released)
	})

	t.Run("RUNS-187 a released run not claimed within the stale age gives up its room", func(t *testing.T) {
		set, running, parked := parkBehindOneSlot(t, "parked-187-stale", 1, 1)
		set.finish(t, running)
		age := func(by time.Duration) {
			t.Helper()
			_, err := testDB.Pool.Exec(set.ctx,
				`UPDATE run_parked SET released_at = now() - $1::interval WHERE released_at IS NOT NULL`, by)
			require.NoError(t, err)
		}

		age(queue.ReadyEmitStaleAfter - 5*time.Second)
		swept, err := set.q.ReleaseParkedRuns(set.ctx, 100)
		require.NoError(t, err)
		assert.Zero(t, swept, "the event is still on its way")

		age(queue.ReadyEmitStaleAfter + time.Second)
		swept, err = set.q.ReleaseParkedRuns(set.ctx, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(1), swept)
		_, released := set.parkedRuns(t)
		assert.ElementsMatch(t, parked, released)

		claimed := set.claimAll(t)
		assert.Len(t, claimed, 1, "the limit still holds at the claim")
		assert.Equal(t, 1, set.active(t))
	})

	t.Run("RUNS-185 a released run whose event is lost is sent again by the reconciler", func(t *testing.T) {
		set, running, _ := parkBehindOneSlot(t, "parked-185-lost", 1)
		set.finish(t, running)

		assert.Equal(t, int64(1), set.reconcileAged(t))
	})

	t.Run("RUNS-187 canceling a released run lets the reconciler release the next one", func(t *testing.T) {
		set, running, parked := parkBehindOneSlot(t, "parked-187-cancel", 1, 1)
		set.finish(t, running)
		require.NoError(t, set.st.UpdateRunStatus(set.ctx, parked[0], domain.RunStateQueued, domain.RunStateCanceled,
			map[string]any{"finished_at": time.Now()}))
		require.Empty(t, set.claimAll(t), "canceling a queued run frees no slot")

		swept, err := set.q.ReleaseParkedRuns(set.ctx, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(1), swept)
		assert.Equal(t, parked[1:], claimedIDs(set.claimAll(t)))
	})
}

func TestRunsParkedOfAJobThatTakesNoRuns(t *testing.T) {
	tests := []struct {
		name  string
		stop  func(*limitedRunSet) error
		start func(*limitedRunSet) error
	}{
		{
			name: "RUNS-187 a paused job's runs are parked until it resumes",
			stop: func(s *limitedRunSet) error {
				return s.st.PauseJob(s.ctx, testutil.AccessProjectScope(s.job.ProjectID), s.job.ID, "test")
			},
			start: func(s *limitedRunSet) error {
				return s.st.ResumeJob(s.ctx, testutil.AccessProjectScope(s.job.ProjectID), s.job.ID)
			},
		},
		{
			name: "RUNS-187 a disabled job's runs are parked until it is enabled",
			stop: func(s *limitedRunSet) error {
				_, err := s.st.BatchUpdateJobsEnabled(s.ctx, testutil.AccessProjectScope(s.job.ProjectID), []string{s.job.ID}, false)
				return err
			},
			start: func(s *limitedRunSet) error {
				_, err := s.st.BatchUpdateJobsEnabled(s.ctx, testutil.AccessProjectScope(s.job.ProjectID), []string{s.job.ID}, true)
				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set := newLimitedRunSet(t, testutil.ID("parked-stopped"))
			runs := []string{set.enqueue(t, ""), set.enqueue(t, "")}
			require.NoError(t, tt.stop(set))

			require.Empty(t, set.claimAll(t))
			waiting, _ := set.parkedRuns(t)
			assert.ElementsMatch(t, runs, waiting)
			assert.Zero(t, returnedEvents(t, set.ctx))

			require.NoError(t, tt.start(set))
			assert.ElementsMatch(t, runs, claimedIDs(set.claimAll(t)))
		})
	}
}

// TestRunsParkedWorkerRoute pins that a released run is sent to the route it was
// parked from, which is where its job's workers poll.
func TestRunsParkedWorkerRoute(t *testing.T) {
	set := newLimitedRunSet(t, testutil.ID("parked-worker"))
	markWorkerJobQueue(t, set.ctx, set.job, "reports")
	set.setLimits(t, 1, 0)
	refs := []domain.WorkerQueueRef{{ProjectID: set.job.ProjectID, QueueName: "reports"}}
	claim := func() []string {
		t.Helper()
		claimed := make([]domain.JobRun, 0, 6*10)
		for range 6 {
			runs, err := set.q.DequeueNForWorkerQueues(set.ctx, 10, refs)
			require.NoError(t, err)
			claimed = append(claimed, runs...)
			time.Sleep(20 * time.Millisecond)
		}
		return claimedIDs(claimed)
	}
	enqueue := func(priority int) string {
		t.Helper()
		run := &domain.JobRun{
			ID: newID(), JobID: set.job.ID, ProjectID: set.job.ProjectID, Priority: priority,
			ExecutionMode: domain.ExecutionModeWorker, QueueName: "reports",
		}
		require.NoError(t, set.q.Enqueue(set.ctx, run))
		return run.ID
	}
	runs := []string{enqueue(2), enqueue(1)}

	require.Equal(t, runs[:1], claim(), "RUNS-185")
	waiting, _ := set.parkedRuns(t)
	require.Equal(t, runs[1:], waiting, "RUNS-185")

	set.finish(t, runs[0])
	assert.Equal(t, runs[1:], claim(), "RUNS-185")
}

// resendDeadLetters has the reconciler send the runs whose event was returned too often and is a dead letter, without
// the wait it has in production. It names only those, so a run whose event was lost in another way stays queued.
func (s *limitedRunSet) resendDeadLetters(ctx context.Context) error {
	tag, err := testDB.Pool.Exec(ctx, `
		UPDATE strait_pgque_ready_events e SET emitted_at = e.emitted_at - interval '1 minute'
		FROM pgque.dead_letter d
		WHERE strpos(d.ev_data, e.run_id::text) > 0 AND e.emitted_at BETWEEN d.ev_time AND d.dl_time`)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	_, err = s.q.ReconcileReadyRuns(ctx, 100)
	return err
}

// TestRunsParkedUnderConcurrentConsumers drives claims, finishes and releases at
// once: the limit holds, every run is claimed once, and no transaction deadlocks.
// A slot that is freed between a claim and its park returns the events of the claim, so an event that keeps losing
// that race ends as a dead letter. One return is allowed here, so that happens in most runs of the test.
func TestRunsParkedUnderConcurrentConsumers(t *testing.T) {
	const runs, limit, consumers = 60, 3, 4
	set := newLimitedRunSet(t, testutil.ID("parked-stress"))
	_, err := testDB.Pool.Exec(set.ctx, `UPDATE pgque.queue SET queue_max_retries = 1`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := testDB.Pool.Exec(context.WithoutCancel(set.ctx), `UPDATE pgque.queue SET queue_max_retries = NULL`)
		assert.NoError(t, err)
	})
	set.setLimits(t, limit, 0)
	for range runs {
		set.enqueue(t, "")
	}

	ctx, cancel := context.WithTimeout(set.ctx, 45*time.Second)
	defer cancel()
	finished := make(chan string, runs)
	// The consumers are one queue, as the pollers of a process are, so an event
	// acked by one is gone for all and only a release brings a parked run back.
	q := queueOn(t, testDB.Pool)
	claimedBy := make([][]string, consumers)
	err = tick.ForEachIndex(ctx, consumers, "consumer", consumers, func(ctx context.Context, i int) error {
		for len(finished) < runs {
			claimed, err := q.DequeueN(ctx, 2)
			if err != nil {
				return err
			}
			var active int
			if err := testDB.Pool.QueryRow(ctx,
				`SELECT count(*) FROM run_slots WHERE definition_id = $1`, set.job.ID).Scan(&active); err != nil {
				return err
			}
			assert.LessOrEqual(t, active, limit, "RUNS-187")
			for _, run := range claimed {
				if err := set.st.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
					map[string]any{"finished_at": time.Now()}); err != nil {
					return err
				}
				claimedBy[i] = append(claimedBy[i], run.ID)
				finished <- run.ID
			}
			if len(claimed) == 0 {
				if i == 0 {
					if err := set.resendDeadLetters(ctx); err != nil {
						return err
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
		return nil
	})
	require.NoError(t, err, "RUNS-187")
	seen := map[string]int{}
	for _, id := range slices.Concat(claimedBy...) {
		seen[id]++
	}
	assert.Len(t, seen, runs, "RUNS-185 every run is released and claimed")
	for id, times := range seen {
		assert.Equal(t, 1, times, "RUNS-187 run %s", id)
	}
	waiting, released := set.parkedRuns(t)
	assert.Empty(t, waiting)
	assert.Empty(t, released)
}

// TestRunsParkedBulkCancelWhileClaiming pins that canceling parked runs while a
// consumer parks and releases them deadlocks neither.
func TestRunsParkedBulkCancelWhileClaiming(t *testing.T) {
	set := newLimitedRunSet(t, testutil.ID("parked-bulk-cancel"))
	set.setLimits(t, 2, 0)

	for round := range 10 {
		ids := make([]string, 0, 12)
		for range 12 {
			ids = append(ids, set.enqueue(t, ""))
		}
		require.NoError(t, set.q.ForceTick(set.ctx, "http"))
		_, err := tick.RunAll(set.ctx, 2, func(_ context.Context, g *tick.Group) (tick.None, error) {
			g.Go("consumer", func(ctx context.Context) (tick.None, error) {
				claimed, err := set.q.DequeueN(ctx, 12)
				for _, run := range claimed {
					// The run may already be canceled.
					_ = set.st.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
						map[string]any{"finished_at": time.Now()})
				}
				return tick.None{}, err
			})
			g.Go("cancel", func(ctx context.Context) ([]store.BulkCancelResult, error) {
				return set.st.BulkCancelRuns(ctx, ids, time.Now(), "test")
			})
			return tick.None{}, nil
		})
		require.NoError(t, err, "RUNS-187 round %d", round)
		_, err = set.st.BulkCancelRuns(set.ctx, ids, time.Now(), "test")
		require.NoError(t, err)
	}
	assert.Zero(t, set.active(t), "RUNS-187")
}
