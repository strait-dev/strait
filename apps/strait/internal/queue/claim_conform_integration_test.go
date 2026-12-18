//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog"
)

// claimLease is how old a heartbeat may be. A test makes a heartbeat older than it, so no test waits.
const claimLease = time.Minute

// The age of a heartbeat in specs/claim: fresh, and past the lease.
const (
	beatFresh  = 0
	beatLapsed = 2
)

func claimModel(config string, hidden int) tracelog.Model {
	return tracelog.Model{
		Spec:   "../../specs/claim/Claim.tla",
		Config: "../../specs/claim/" + config + ".cfg",
		Hidden: hidden,
	}
}

// nobody is the None of specs/claim: no event and no claim.
func nobody() []any { return []any{"none", 0} }

// claimTrace records what the engine processes, the reapers and the retry release of a test do to
// the runs of one job, in the names of specs/claim. The rows are read after each committed
// transaction. What only a process knows, such as the claim it believes it holds, is kept here.
type claimTrace struct {
	*limitedRunSet

	t        *testing.T
	consumer string
	log      tracelog.Log
	names    map[string]string

	inbox, toAck, tok, seen map[string]any
	held                    map[string]any
}

// newClaimTrace stores one run for each name, in the claim order of the names, for a job with two
// attempts and the limit.
func newClaimTrace(t *testing.T, limit int, names ...string) *claimTrace {
	t.Helper()
	c := &claimTrace{
		limitedRunSet: newLimitedRunSet(t, testutil.ID("claim-conform")),
		t:             t,
		consumer:      "claim-conform-" + newID(),
		names:         map[string]string{},
		inbox:         map[string]any{}, toAck: map[string]any{}, tok: map[string]any{}, seen: map[string]any{},
		held: map[string]any{},
	}
	_, err := testDB.Pool.Exec(c.ctx, `UPDATE jobs SET max_attempts = 2, max_concurrency = $2 WHERE id = $1`, c.job.ID, limit)
	require.NoError(t, err)
	producer := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), c.config())
	require.NoError(t, producer.PrepareRouteForJob(c.ctx, c.job))
	for i, name := range names {
		run := &domain.JobRun{ID: newID(), JobID: c.job.ID, ProjectID: c.job.ProjectID, Priority: 100 - i}
		require.NoError(t, producer.Enqueue(c.ctx, run))
		c.names[run.ID] = name
	}
	c.limitedRunSet.q = producer
	c.see()
	return c
}

func (c *claimTrace) config() queue.PgQueConfig {
	return queue.PgQueConfig{TickInterval: time.Hour, ConsumerName: c.consumer, NackDelay: time.Millisecond, Lease: claimLease}
}

func (c *claimTrace) id(name string) string {
	id, _ := lo.FindKey(c.names, name)
	return id
}

// state is the variables of the model as the committed rows have them, and what the processes know.
func (c *claimTrace) state() tracelog.State {
	c.t.Helper()
	// A function of the model with this key may have more keys than the line names.
	partial := func(known map[string]any) map[string]any {
		return lo.Assign(known, map[string]any{"...": 0})
	}
	state, attempt, gen := map[string]any{}, map[string]any{}, map[string]any{}
	retry, slot, age := map[string]any{}, map[string]any{}, map[string]any{}
	events := []any{}
	for id, name := range c.names {
		var status string
		var attemptNow, generation, slotOf int
		var due, parked bool
		var lapsed *bool
		// The slot row names no claim. It is of the claim that opened or continued the last attempt.
		require.NoError(c.t, testDB.Pool.QueryRow(c.ctx, `
			SELECT r.state, r.attempt, r.ready_generation, r.next_retry_at IS NOT NULL,
			       CASE WHEN EXISTS (SELECT 1 FROM run_slots s WHERE s.run_id = r.id) THEN a.claim_generation ELSE 0 END,
			       EXISTS (SELECT 1 FROM run_parked p WHERE p.run_id = r.id
			               AND p.ready_generation = r.ready_generation AND p.released_at IS NULL),
			       CASE WHEN r.state = 'running' THEN a.heartbeat_at < now() - a.lease_duration END
			FROM runs r
			LEFT JOIN LATERAL (SELECT * FROM run_attempts a WHERE a.run_id = r.id
			                   ORDER BY a.attempt_number DESC LIMIT 1) a ON true
			WHERE r.id = $1`, id).Scan(&status, &attemptNow, &generation, &due, &slotOf, &parked, &lapsed))
		state[name], attempt[name], gen[name], retry[name], slot[name] = status, attemptNow, generation, due, slotOf
		if lapsed != nil {
			age[name] = lo.Ternary(*lapsed, beatLapsed, beatFresh)
		}
		if parked {
			// The event of a parked run is finished and sent again when there is room, which the model
			// shows as an event nobody can read until then.
			events = append(events, []any{name, generation})
		}
	}
	unfinished, err := unfinishedEvents(c.ctx, c.consumer)
	require.NoError(c.t, err)
	for _, event := range unfinished {
		events = append(events, []any{c.names[event.RunID], event.Generation})
	}
	return tracelog.State{
		"state": state, "attempt": attempt, "gen": gen, "retryPending": retry, "slot": slot,
		"age": partial(age), "log": events,
		"inbox": partial(c.inbox), "toAck": partial(c.toAck), "seen": partial(c.seen),
		"tok": partial(c.tok), "held": partial(c.held),
	}
}

func (c *claimTrace) see() {
	c.t.Helper()
	c.step("")
}

// step records one step with the rows as they are now, and no name for a line that only looks.
func (c *claimTrace) step(action string, params ...any) {
	c.t.Helper()
	c.record(c.state(), action, params...)
}

func (c *claimTrace) record(state tracelog.State, action string, params ...any) {
	c.t.Helper()
	if action == "" {
		c.log.See(state)
		return
	}
	require.NoError(c.t, c.log.Do(action, func() (tracelog.State, error) { return state, nil }, params...))
}

// engineProcess is one engine process that claims. Each transaction of its claims is a step.
type engineProcess struct {
	trace *claimTrace
	name  string
	pool  *stagedPool
	queue *queue.PgQueQueue
	// then runs once, right after the named transaction of this process committed.
	then map[claimStage]func()
}

func (c *claimTrace) process(name string) *engineProcess {
	c.t.Helper()
	p := &engineProcess{trace: c, name: name, then: map[claimStage]func(){}}
	p.pool = &stagedPool{Pool: testDB.Pool, refused: map[claimStage]bool{}, committed: p.committed}
	p.queue = queue.NewPgQueQueue(p.pool, queue.NewPostgresRunWriter(testDB.Pool), c.config())
	p.forget()
	return p
}

// forget is what the process knows after it starts.
func (p *engineProcess) forget() {
	p.trace.inbox[p.name], p.trace.toAck[p.name] = nobody(), nobody()
	p.trace.tok[p.name], p.trace.held[p.name] = nobody(), 0
}

func (p *engineProcess) committed(stage claimStage) {
	c := p.trace
	switch stage {
	case stageReceive:
		events, err := unfinishedEvents(c.ctx, c.consumer)
		require.NoError(c.t, err)
		batch := lo.Filter(events, func(e readyEvent, _ int) bool { return e.Place == eventInBatch })
		if len(batch) == 0 {
			return
		}
		require.Len(c.t, batch, 1, "the model reads one event at a time")
		c.inbox[p.name] = []any{c.names[batch[0].RunID], batch[0].Generation}
		c.step("Receive", p.name, c.names[batch[0].RunID])
	case stageClaim:
		c.toAck[p.name], c.inbox[p.name] = c.inbox[p.name], nobody()
		// The answer is on its way, so the line does not say what the process holds.
		delete(c.tok, p.name)
		delete(c.held, p.name)
		c.step("ClaimRun", p.name)
	case stageAck:
		c.toAck[p.name] = nobody()
		c.step("Ack", p.name)
	case stagePark, stageReturn:
		c.t.Errorf("%s: no run of this test is over a limit or returned", stage)
	}
	if then := p.then[stage]; then != nil {
		delete(p.then, stage)
		then()
	}
}

// claim claims one run and returns it, or nil when the process got none.
func (p *engineProcess) claim() *domain.JobRun {
	c := p.trace
	c.t.Helper()
	runs, err := p.queue.DequeueN(c.ctx, 1)
	require.NoError(c.t, err)
	c.tok[p.name], c.held[p.name] = nobody(), 0
	if len(runs) == 0 {
		c.see()
		return nil
	}
	c.tok[p.name] = []any{c.names[runs[0].ID], runs[0].ClaimGeneration}
	c.held[p.name] = runs[0].Attempt
	c.see()
	return &runs[0]
}

// kill stops the process: what it knew is gone, and the rows stay.
func (p *engineProcess) kill() {
	p.forget()
	p.trace.step("Crash", p.name)
}

// holding is the context of the process that holds the claim.
func (c *claimTrace) holding(run *domain.JobRun) context.Context {
	return store.WithRunClaim(c.ctx, run.ID, run.ClaimGeneration)
}

func (p *engineProcess) complete(run *domain.JobRun) error {
	c := p.trace
	err := c.st.UpdateRunStatus(c.holding(run), run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil)
	c.tok[p.name], c.held[p.name] = nobody(), 0
	c.step("Complete", p.name)
	return err
}

func (p *engineProcess) fail(run *domain.JobRun) {
	c := p.trace
	c.t.Helper()
	require.NoError(c.t, c.st.UpdateRunStatus(c.holding(run), run.ID, domain.RunStateRunning, domain.RunStateQueued,
		map[string]any{"attempt": run.Attempt + 1, "next_retry_at": time.Now()}))
	c.tok[p.name], c.held[p.name] = nobody(), 0
	c.step("Fail", p.name)
}

// silence makes the last heartbeat of the run older than its lease.
func (c *claimTrace) silence(name string) {
	c.t.Helper()
	_, err := testDB.Pool.Exec(c.ctx,
		`UPDATE run_attempts SET heartbeat_at = now() - 2 * lease_duration WHERE run_id = $1 AND outcome IS NULL`, c.id(name))
	require.NoError(c.t, err)
}

// lapse lets the lease of a run pass whose holder is gone.
func (c *claimTrace) lapse(name string) {
	c.t.Helper()
	halfway := c.state()
	halfway["age"] = map[string]any{"...": 0}
	c.record(halfway, "Tick", name)
	c.silence(name)
	c.step("Tick", name)
}

// retryNow makes the wait of a retry pass and runs the release of due retries.
func (c *claimTrace) retryNow(name string) {
	c.t.Helper()
	_, err := testDB.Pool.Exec(c.ctx, `UPDATE runs SET next_retry_at = now() WHERE id = $1`, c.id(name))
	require.NoError(c.t, err)
	released, err := c.q.ActivateDueRuns(c.ctx, 10)
	require.NoError(c.t, err)
	require.EqualValues(c.t, 1, released)
	c.step("ReleaseRetry", name)
}

// reaperStore is the store of one lost-worker reaper. It records the scan and the write, and runs
// between in the middle.
type reaperStore struct {
	*store.Queries

	trace   *claimTrace
	name    string
	between func()
}

func (s *reaperStore) ListStaleRuns(ctx context.Context, threshold time.Duration) ([]domain.JobRun, error) {
	runs, err := s.Queries.ListStaleRuns(ctx, threshold)
	if err != nil || len(runs) == 0 {
		return runs, err
	}
	run := s.trace.names[runs[0].ID]
	s.trace.seen[s.name] = []any{run, runs[0].ClaimGeneration}
	s.trace.step("ReapScan", s.name, run)
	if s.between != nil {
		s.between()
	}
	return runs, nil
}

func (s *reaperStore) MoveRuns(ctx context.Context, moves []store.RunMove) ([]error, error) {
	results, err := s.Queries.MoveRuns(ctx, moves)
	s.trace.seen[s.name] = nobody()
	s.trace.step("ReapWrite", s.name)
	return results, err
}

// reap runs one pass of the real reaper, with between after its scan.
func (c *claimTrace) reap(name string, between func()) {
	s := &reaperStore{Queries: c.st, trace: c, name: name, between: between}
	scheduler.NewReaper(s, time.Minute, claimLease, time.Hour, time.Hour, false, nil).ReapOnce(c.ctx)
}

// TestConform_Claim holds the claim, the heartbeat, the lost-worker reaper and the retry release
// to specs/claim.
func TestConform_Claim(t *testing.T) {
	t.Run("TOOL-300 two processes read one event, and the one that wins dies before it finishes the batch", func(t *testing.T) {
		c := newClaimTrace(t, 0, "a")
		loser, winner := c.process("w1"), c.process("w2")
		loser.then[stageReceive] = func() {
			winner.pool.refused[stageAck] = true
			require.NotNil(t, winner.claim())
			winner.kill()
		}
		require.Nil(t, loser.claim(), "the run is taken")

		// Both reapers find the lost claim. One spends the attempt, the other finds it spent.
		c.lapse("a")
		c.reap("r1", func() { c.reap("r2", nil) })
		c.retryNow("a")

		// The last attempt is lost as well, after a kill between the read and the claim.
		dies := c.process("w1")
		dies.pool.refused[stageClaim] = true
		_, err := dies.queue.DequeueN(c.ctx, 1)
		require.Error(t, err)
		dies.kill()
		last := c.process("w2")
		require.NotNil(t, last.claim(), "the batch that was not finished comes again")
		c.silence("a")
		c.step("Stall", "a")
		c.reap("r1", nil)
		tracelog.Conform(t, &c.log, claimModel("Claim", 0))

		var state string
		require.NoError(t, testDB.Pool.QueryRow(c.ctx, `SELECT state FROM runs WHERE id = $1`, c.id("a")).Scan(&state))
		assert.Equal(t, "dead_letter", state)
	})

	t.Run("TOOL-300 a run that was paused and resumed refuses its old holder, and a heartbeat stops the reaper", func(t *testing.T) {
		c := newClaimTrace(t, 0, "a")
		pipelineRunID := c.ownByPipeline("a")
		old, next := c.process("w1"), c.process("w2")
		lost := old.claim()
		require.NotNil(t, lost)

		paused, err := c.st.MarkJobRunsPausedByPipelineRun(c.ctx, pipelineRunID)
		require.NoError(t, err)
		require.EqualValues(t, 1, paused)
		resumed, err := c.q.RequeuePausedJobRuns(c.ctx, pipelineRunID)
		require.NoError(t, err)
		require.EqualValues(t, 1, resumed)
		c.step("PauseResume", "a")

		run := next.claim()
		require.NotNil(t, run)
		require.ErrorIs(t, c.st.UpdateHeartbeat(c.holding(lost), lost.ID), store.ErrRunConflict)
		c.see()
		require.ErrorIs(t, old.complete(lost), store.ErrRunConflict)

		c.silence("a")
		c.step("Stall", "a")
		c.reap("r1", func() {
			require.NoError(t, c.st.UpdateHeartbeat(c.holding(run), run.ID))
			c.step("Heartbeat", next.name)
		})
		// The call fails, and the next attempt completes the run.
		next.fail(run)
		c.retryNow("a")
		again := next.claim()
		require.NotNil(t, again)
		require.NoError(t, next.complete(again))
		tracelog.Conform(t, &c.log, claimModel("Claim", 0))
	})

	t.Run("TOOL-300 a cancel that waited for a claim frees the slot of the claim", func(t *testing.T) {
		c := cancelDuringAReclaim(t)
		tracelog.Conform(t, &c.log, claimModel("ClaimCancel", reclaimSteps))

		// The same run with the slot still there at the end, which is what a cancel leaves behind when
		// it frees only the slot its snapshot shows.
		leaked := c.log.WithLast(1, func(state tracelog.State) { state["slot"] = map[string]any{"a": 2, "b": 0} })
		tracelog.Refused(t, leaked, claimModel("ClaimCancel", reclaimSteps))
		tracelog.Refused(t, leaked, claimModel("ClaimBrokenLateSlot", reclaimSteps))
	})

	t.Run("TOOL-300 two processes claim two runs of a job with one slot at the same time", func(t *testing.T) {
		// The order of the commits is not known, so the log has the state before and after, and the
		// checker looks for an order.
		race := claimModel("ClaimSlots", 7)
		for range 5 {
			c := newClaimTrace(t, 1, "a", "b")
			processes := []*engineProcess{c.process("w1"), c.process("w2")}
			claimed, errs := make([][]domain.JobRun, len(processes)), make([]error, len(processes))
			g := tasks.New(t)
			for i, p := range processes {
				p.pool.committed = func(claimStage) {}
				g.Go(func() { claimed[i], errs[i] = p.queue.DequeueN(c.ctx, 1) })
			}
			g.Wait()
			for i, p := range processes {
				require.NoError(t, errs[i])
				for _, run := range claimed[i] {
					c.tok[p.name], c.held[p.name] = []any{c.names[run.ID], run.ClaimGeneration}, run.Attempt
				}
			}
			require.Len(t, append(claimed[0], claimed[1]...), 1, "the job has one slot")
			c.see()
			tracelog.Conform(t, &c.log, race)
		}
	})

	t.Run("TOOL-300 a run the old holder finished after a resume is refused", func(t *testing.T) {
		c := newClaimTrace(t, 0, "a")
		pipelineRunID := c.ownByPipeline("a")
		old, next := c.process("w1"), c.process("w2")
		lost := old.claim()
		_, err := c.st.MarkJobRunsPausedByPipelineRun(c.ctx, pipelineRunID)
		require.NoError(t, err)
		_, err = c.q.RequeuePausedJobRuns(c.ctx, pipelineRunID)
		require.NoError(t, err)
		c.step("PauseResume", "a")
		require.NotNil(t, next.claim())

		// The same write without its claim, so nothing tells the old holder from the new one.
		lost.ClaimGeneration = 0
		require.NoError(t, old.complete(lost))
		tracelog.Refused(t, &c.log, claimModel("Claim", 0))
	})
}

// ownByPipeline makes the run the job run of a pipeline step, whose pause and resume reach it.
func (c *claimTrace) ownByPipeline(name string) (pipelineRunID string) {
	c.t.Helper()
	id, project := c.id(name), c.job.ProjectID
	pipeline := testutil.MustCreatePipeline(c.t, c.ctx, c.st, &testutil.PipelineOpts{ProjectID: &project})
	step := testutil.MustCreatePipelineStep(c.t, c.ctx, c.st, pipeline.ID, &testutil.PipelineStepOpts{JobID: &c.job.ID})
	run := testutil.MustCreatePipelineRun(c.t, c.ctx, c.st, pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &project})
	testutil.MustCreatePipelineStepRun(c.t, c.ctx, c.st, run.ID, step.ID, &testutil.PipelineStepRunOpts{JobRunID: &id})
	return run.ID
}

// reclaimSteps is the steps of the model between the start of the cancel and its end that
// cancelDuringAReclaim makes in one transaction: Fail, ReleaseRetry, Receive, ClaimRun and Ack.
const reclaimSteps = 5

// cancelDuringAReclaim cancels a running run while the transaction that holds its row requeues it and
// claims it again, so the snapshot of the cancel shows the slot of a claim that is gone.
func cancelDuringAReclaim(t *testing.T) *claimTrace {
	t.Helper()
	c := newClaimTrace(t, 1, "a", "b")
	first := c.process("w1")
	// The batch holds both events, so its steps have no names here.
	first.pool.committed = func(claimStage) {}
	c.toAck["w1"] = []any{"a", 1}
	run := first.claim()
	require.NotNil(t, run)
	c.process("w2")

	holder, err := testDB.Pool.Begin(c.ctx)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback(context.WithoutCancel(c.ctx)) }()
	_, err = holder.Exec(c.ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, run.ID)
	require.NoError(t, err)
	var canceled []store.BulkCancelResult
	var cancelErr error
	g := tasks.New(t)
	g.Go(func() { canceled, cancelErr = c.st.BulkCancelRuns(c.ctx, []string{run.ID}, time.Now(), "test") })
	waitForLockWaiter(c.ctx, t)
	c.step("CancelBegin", "a")

	require.NoError(t, store.New(holder).UpdateRunStatus(c.holding(run), run.ID, domain.RunStateRunning, domain.RunStateQueued,
		map[string]any{"attempt": 2}))
	_, err = holder.Exec(c.ctx, `
		WITH moved AS (
			UPDATE runs r SET state = 'running', started_at = now() WHERE r.id = $1
			RETURNING old.state AS from_state, r.*
		)`+store.RunClaimEffects("interval '1 minute'")+`
		SELECT 1`, run.ID)
	require.NoError(t, err)
	require.NoError(t, holder.Commit(c.ctx))
	g.Wait()
	require.NoError(t, cancelErr)
	require.Len(t, canceled, 1)
	c.tok["w1"], c.held["w1"] = nobody(), 0
	c.tok["w2"], c.held["w2"] = []any{"a", 2}, 2
	c.step("CancelMove")
	return c
}
