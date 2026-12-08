package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// batchReaperStore records the statements a run pass makes.
type batchReaperStore struct {
	*mockReaperStore
	// refused rows are fenced out alone; a poisoned row, or down, fails the whole statement.
	refused  map[string]error
	poisoned map[string]error
	down     error
	jobsErr  error

	jobReads      [][]string
	statements    [][]store.RunMove
	past          []domain.JobRun
	canceledUnder [][]string
}

func (s *batchReaperStore) GetJobsByIDs(ctx context.Context, system store.SystemScope, ids []string) (map[string]*domain.Job, error) {
	s.jobReads = append(s.jobReads, ids)
	if s.jobsErr != nil {
		return nil, s.jobsErr
	}
	return s.mockReaperStore.GetJobsByIDs(ctx, system, ids)
}

func (s *batchReaperStore) MoveRuns(_ context.Context, moves []store.RunMove) ([]error, error) {
	s.statements = append(s.statements, moves)
	if s.down != nil {
		return nil, s.down
	}
	results := make([]error, len(moves))
	for i, move := range moves {
		if err := s.poisoned[move.RunID]; err != nil {
			return nil, err
		}
		results[i] = s.refused[move.RunID]
	}
	return results, nil
}

func (s *batchReaperStore) ListRunsPastDeadline(context.Context) ([]domain.JobRun, error) {
	return s.past, nil
}

func (s *batchReaperStore) CancelDescendantsOfRuns(_ context.Context, parentIDs []string, _ time.Time, _ string) (int64, error) {
	s.canceledUnder = append(s.canceledUnder, parentIDs)
	return 0, nil
}

type fakeDeadLetterCap struct {
	reject map[string]bool
	limits store.DLQLimits
	asked  [][]store.DLQScope
}

func (c *fakeDeadLetterCap) AdmitDeadLetters(_ context.Context, scopes []store.DLQScope) ([]bool, error) {
	c.asked = append(c.asked, scopes)
	return lo.Map(scopes, func(s store.DLQScope, _ int) bool { return !c.reject[s.JobID] }), nil
}

func (c *fakeDeadLetterCap) TrimOnEntry() store.DLQLimits { return c.limits }

// callbackLog records the runs the workflow engine is told ended.
type callbackLog struct {
	mockWorkflowCallback
	ended []string
}

func (c *callbackLog) OnJobRunTerminal(_ context.Context, run *domain.JobRun) error {
	c.ended = append(c.ended, run.ID+":"+string(run.Status))
	return nil
}

func staleRun(id, jobID string, attempt int) domain.JobRun {
	beat := time.Unix(1_700_000_000, 0)
	return domain.JobRun{
		ID: id, JobID: jobID, ProjectID: "project-1", Status: domain.RunStateRunning,
		Attempt: attempt, ClaimGeneration: 7, HeartbeatAt: &beat,
	}
}

// staleStore serves runs of one job with three attempts.
func staleStore(runs ...domain.JobRun) *batchReaperStore {
	return &batchReaperStore{mockReaperStore: &mockReaperStore{
		listStaleRunsFn: func(context.Context, time.Duration) ([]domain.JobRun, error) { return runs, nil },
		getJobFn: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, MaxAttempts: 3}, nil
		},
		updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
			return errors.New("a run pass moves its runs in one statement")
		},
	}}
}

func movedIDs(moves []store.RunMove) []string {
	return lo.Map(moves, func(m store.RunMove, _ int) string { return m.RunID + ">" + string(m.To) })
}

func TestReaper_StaleRunsAreMovedAsOneBatch(t *testing.T) {
	t.Parallel()

	reaper := func(s ReaperStore, callback WorkflowCallback) *Reaper {
		return NewReaper(s, time.Second, 30*time.Second, 0, 0, false, callback)
	}

	t.Run("RUNS-268 RUNS-269 a pass reads its jobs once and moves its runs in one fenced statement", func(t *testing.T) {
		t.Parallel()
		runs := []domain.JobRun{staleRun("retry-1", "job-1", 1), staleRun("dead-1", "job-1", 3), staleRun("retry-2", "job-2", 2)}
		s := staleStore(runs...)
		callbacks := &callbackLog{}

		reaper(s, callbacks).reapStale(context.Background())

		require.Len(t, s.jobReads, 1)
		assert.ElementsMatch(t, []string{"job-1", "job-2"}, lo.Uniq(s.jobReads[0]))
		require.Len(t, s.statements, 1)
		moves := lo.KeyBy(s.statements[0], func(m store.RunMove) string { return m.RunID })
		require.Len(t, moves, 3)
		for _, run := range runs {
			assert.Equal(t, int64(7), moves[run.ID].Claim, run.ID)
			assert.Equal(t, &store.RunSilence{LastBeat: run.HeartbeatAt}, moves[run.ID].Silence, run.ID)
			assert.Equal(t, domain.RunStateRunning, moves[run.ID].From, run.ID)
		}
		assert.Equal(t, domain.RunStateQueued, moves["retry-1"].To)
		assert.Equal(t, 2, moves["retry-1"].Fields["attempt"])
		assert.Equal(t, 3, moves["retry-2"].Fields["attempt"])
		assert.Equal(t, "heartbeat lost; retry scheduled", moves["retry-1"].Fields["error"])
		assert.Equal(t, domain.RunStateDeadLetter, moves["dead-1"].To)
		assert.Equal(t, domain.FailureReasonCrash, moves["dead-1"].Fields["failure_reason"])
		assert.Equal(t, []string{"dead-1:dead_letter"}, callbacks.ended)
	})

	t.Run("RUNS-092 a run that moved on is left alone and the rest are handled", func(t *testing.T) {
		t.Parallel()
		s := staleStore(staleRun("gone", "job-1", 3), staleRun("dead", "job-1", 3))
		s.refused = map[string]error{"gone": store.ErrRunConflict}
		callbacks := &callbackLog{}

		reaper(s, callbacks).reapStale(context.Background())

		assert.Len(t, s.statements, 1)
		assert.Equal(t, []string{"dead:dead_letter"}, callbacks.ended)
	})

	t.Run("RUNS-142 a run the cap turns away ends failed and does not make room", func(t *testing.T) {
		t.Parallel()
		s := staleStore(staleRun("kept", "job-open", 3), staleRun("turned-away", "job-full", 3))
		limits := store.DLQLimits{MaxPerJob: 5}
		limit := &fakeDeadLetterCap{reject: map[string]bool{"job-full": true}, limits: limits}

		reaper(s, nil).WithDeadLetterCap(limit).reapStale(context.Background())

		require.Len(t, limit.asked, 1)
		assert.Len(t, limit.asked[0], 2)
		require.Len(t, s.statements, 1)
		assert.ElementsMatch(t, []string{"kept>dead_letter", "turned-away>failed"}, movedIDs(s.statements[0]))
		turned, _ := lo.Find(s.statements[0], func(m store.RunMove) bool { return m.RunID == "turned-away" })
		assert.Equal(t, "dlq overflow: cap reached before dead-lettering run: heartbeat lost", turned.Fields["error"])
		assert.Zero(t, turned.DeadLetterLimits)
	})

	t.Run("RUNS-142 only the moves into the dead-letter queue carry its trim", func(t *testing.T) {
		t.Parallel()
		s := staleStore(staleRun("dead", "job-1", 3), staleRun("retry", "job-1", 1))
		limits := store.DLQLimits{MaxPerJob: 5, MaxPerProject: 50}

		reaper(s, nil).WithDeadLetterCap(&fakeDeadLetterCap{limits: limits}).reapStale(context.Background())

		require.Len(t, s.statements, 1)
		moves := lo.KeyBy(s.statements[0], func(m store.RunMove) string { return m.RunID })
		assert.Equal(t, limits, moves["dead"].DeadLetterLimits)
		assert.Zero(t, moves["retry"].DeadLetterLimits)
	})

	t.Run("a row the database refuses is found by moving the runs one at a time", func(t *testing.T) {
		t.Parallel()
		s := staleStore(staleRun("a", "job-1", 3), staleRun("bad", "job-1", 3), staleRun("c", "job-1", 3))
		s.poisoned = map[string]error{"bad": errors.New("invalid byte sequence")}
		callbacks := &callbackLog{}

		reaper(s, callbacks).reapStale(context.Background())

		assert.Equal(t, []int{3, 1, 1, 1}, lo.Map(s.statements, func(m []store.RunMove, _ int) int { return len(m) }))
		assert.Equal(t, []string{"a:dead_letter", "c:dead_letter"}, callbacks.ended)
	})

	t.Run("a database that is down is not asked once for every run", func(t *testing.T) {
		t.Parallel()
		runs := lo.Times(50, func(i int) domain.JobRun { return staleRun(lo.RandomString(8, lo.LettersCharset), "job-1", 1) })
		s := staleStore(runs...)
		s.down = errors.New("connection refused")

		reaper(s, nil).reapStale(context.Background())

		assert.Len(t, s.statements, 1+reaperMoveFailureLimit)
	})

	t.Run("a job that cannot be read defers only its own runs", func(t *testing.T) {
		t.Parallel()
		s := staleStore(staleRun("unread", "job-bad", 1), staleRun("read", "job-ok", 1))
		s.jobsErr = errors.New("scan job")
		s.getJobFn = func(_ context.Context, id string) (*domain.Job, error) {
			if id == "job-bad" {
				return nil, errors.New("scan job")
			}
			return &domain.Job{ID: id, MaxAttempts: 3}, nil
		}

		reaper(s, nil).reapStale(context.Background())

		require.Len(t, s.statements, 1)
		assert.Equal(t, []string{"read>queued"}, movedIDs(s.statements[0]))
	})
}

func TestReaper_ExpiryPassesMoveAsOneBatch(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-058 RUNS-059 expired runs move in one statement and a lost race is skipped", func(t *testing.T) {
		t.Parallel()
		s := staleStore()
		s.listExpiredRunsFn = func(context.Context) ([]domain.JobRun, error) {
			return []domain.JobRun{
				{ID: "queued", Status: domain.RunStateQueued},
				{ID: "claimed", Status: domain.RunStateQueued},
				{ID: "scheduled", Status: domain.RunStateScheduled},
			}, nil
		}
		s.refused = map[string]error{"claimed": store.ErrRunConflict}
		callbacks := &callbackLog{}

		NewReaper(s, time.Second, 30*time.Second, 0, 0, false, callbacks).reapExpired(context.Background())

		require.Len(t, s.statements, 1)
		assert.Equal(t, []string{"queued>expired", "claimed>expired", "scheduled>expired"}, movedIDs(s.statements[0]))
		assert.Equal(t, domain.RunStateScheduled, s.statements[0][2].From)
		assert.Equal(t, "run expired", s.statements[0][2].Fields["error"])
		assert.Equal(t, []string{"queued:expired", "scheduled:expired"}, callbacks.ended)
	})

	t.Run("RUNS-127 runs past their run timeout move in one statement and their children are canceled in one", func(t *testing.T) {
		t.Parallel()
		s := staleStore()
		s.past = []domain.JobRun{
			{ID: "running", Status: domain.RunStateRunning},
			{ID: "finished", Status: domain.RunStateRunning},
			{ID: "waiting", Status: domain.RunStateWaiting},
		}
		s.refused = map[string]error{"finished": store.ErrRunConflict}
		callbacks := &callbackLog{}

		NewReaper(s, time.Second, 30*time.Second, 0, 0, false, callbacks).reapRunDeadlines(context.Background())

		require.Len(t, s.statements, 1)
		assert.Equal(t, []string{"running>timed_out", "finished>timed_out", "waiting>timed_out"}, movedIDs(s.statements[0]))
		assert.Equal(t, [][]string{{"running", "waiting"}}, s.canceledUnder)
		assert.Equal(t, []string{"running:timed_out", "waiting:timed_out"}, callbacks.ended)
	})

	t.Run("a pass with nothing to do writes nothing", func(t *testing.T) {
		t.Parallel()
		s := staleStore()
		limit := &fakeDeadLetterCap{}
		reaper := NewReaper(s, time.Second, 30*time.Second, 0, 0, false, nil).WithDeadLetterCap(limit)

		reaper.reapStale(context.Background())
		reaper.reapExpired(context.Background())
		reaper.reapRunDeadlines(context.Background())

		assert.Empty(t, s.jobReads)
		assert.Empty(t, s.statements)
		assert.Empty(t, s.canceledUnder)
		assert.Empty(t, limit.asked)
	})
}

// batchCallback is a workflow engine that takes the ended runs of a pass together.
type batchCallback struct {
	mockWorkflowCallback
	calls  [][]string
	claims []int64
	err    error
}

func (c *batchCallback) OnJobRunTerminal(context.Context, *domain.JobRun) error {
	return errors.New("a pass tells a batching engine about its runs in one call")
}

func (c *batchCallback) OnJobRunsTerminal(ctx context.Context, runs []*domain.JobRun) error {
	c.calls = append(c.calls, lo.Map(runs, func(run *domain.JobRun, _ int) string { return run.ID + ":" + string(run.Status) }))
	for _, run := range runs {
		c.claims = append(c.claims, store.RunClaim(ctx, run.ID))
	}
	return c.err
}

func TestReaper_EndedRunsReachABatchingEngineTogether(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-269 a stale pass tells the engine once, holding the claim it judged of each run", func(t *testing.T) {
		t.Parallel()
		first, second := staleRun("dead-1", "job-1", 3), staleRun("dead-2", "job-1", 3)
		second.ClaimGeneration = 9
		s := staleStore(first, staleRun("retry", "job-1", 1), second)
		engine := &batchCallback{}

		NewReaper(s, time.Second, 30*time.Second, 0, 0, false, engine).reapStale(context.Background())

		assert.Equal(t, [][]string{{"dead-1:dead_letter", "dead-2:dead_letter"}}, engine.calls)
		assert.Equal(t, []int64{7, 9}, engine.claims)
	})

	t.Run("RUNS-058 an expiry pass tells the engine once and a failure is not retried run by run", func(t *testing.T) {
		t.Parallel()
		s := staleStore()
		s.listExpiredRunsFn = func(context.Context) ([]domain.JobRun, error) {
			return []domain.JobRun{{ID: "a", Status: domain.RunStateQueued}, {ID: "b", Status: domain.RunStateQueued}}, nil
		}
		engine := &batchCallback{err: errors.New("engine unavailable")}

		NewReaper(s, time.Second, 30*time.Second, 0, 0, false, engine).reapExpired(context.Background())

		assert.Equal(t, [][]string{{"a:expired", "b:expired"}}, engine.calls)
	})

	t.Run("RUNS-269 an engine that does not batch is told run by run, and one failure does not stop the rest", func(t *testing.T) {
		t.Parallel()
		s := staleStore(staleRun("dead-1", "job-1", 3), staleRun("dead-2", "job-1", 3))
		var told []string
		engine := &mockWorkflowCallback{onJobRunTerminalFn: func(_ context.Context, run *domain.JobRun) error {
			told = append(told, run.ID+":"+string(run.Status))
			return errors.New("engine unavailable")
		}}

		NewReaper(s, time.Second, 30*time.Second, 0, 0, false, engine).reapStale(context.Background())

		assert.Equal(t, []string{"dead-1:dead_letter", "dead-2:dead_letter"}, told)
	})

	t.Run("a pass that ends nothing does not call the engine", func(t *testing.T) {
		t.Parallel()
		engine := &batchCallback{}
		s := staleStore(staleRun("retry", "job-1", 1))

		reaper := NewReaper(s, time.Second, 30*time.Second, 0, 0, false, engine)
		reaper.reapStale(context.Background())
		reaper.reapExpired(context.Background())

		assert.Empty(t, engine.calls)
	})
}
