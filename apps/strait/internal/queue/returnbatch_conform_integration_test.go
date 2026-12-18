//go:build integration

package queue_test

import (
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog"
)

// everyEvent is a claim size that takes the whole batch of a test in one slice.
const everyEvent = 10

// batchSteps is how many steps of specs/returnbatch may pass between two lines of a recording: a
// slice is taken in memory, and a claim that leaves no run of a limited job sends no park.
const batchSteps = 2

func batchModel(config string) tracelog.Model {
	return tracelog.Model{
		Spec:   "../../specs/returnbatch/ReturnBatch.tla",
		Config: "../../specs/returnbatch/" + config + ".cfg",
		Hidden: batchSteps,
	}
}

// batchTrace records what the consumers of one job with a concurrency limit do with its ready
// events, in the names of specs/returnbatch. Every line is read from the committed rows. The slices
// a process holds are in its memory alone, so no line names them.
type batchTrace struct {
	*limitedRunSet

	t        *testing.T
	consumer string
	log      tracelog.Log
	lines    []traceLine
	names    map[string]string
	runs     []string
}

// newBatchTrace stores the runs r1, r2 and r3 in claim order, each with the concurrency key given for
// it, for a job with the limits. An event is redelivered once and then is a dead letter.
func newBatchTrace(t *testing.T, limit, keyLimit int, keys ...string) *batchTrace {
	t.Helper()
	b := &batchTrace{
		limitedRunSet: newLimitedRunSet(t, testutil.ID("returnbatch-conform")),
		t:             t,
		consumer:      "returnbatch-conform-" + newID(),
		names:         map[string]string{},
	}
	b.setLimits(t, limit, keyLimit)
	b.q = queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), b.config())
	require.NoError(t, b.q.PrepareRouteForJob(b.ctx, b.job))
	b.exec(`SELECT pgque.set_queue_config($1, 'max_retries', '1')`, httpQueueName())
	for i, key := range keys {
		run := &domain.JobRun{
			ID: newID(), JobID: b.job.ID, ProjectID: b.job.ProjectID, ConcurrencyKey: key, Priority: 100 - i,
		}
		require.NoError(t, b.q.Enqueue(b.ctx, run))
		b.names[run.ID] = []string{"r1", "r2", "r3"}[i]
		b.runs = append(b.runs, run.ID)
	}
	b.step("")
	return b
}

func (b *batchTrace) config() queue.PgQueConfig {
	return queue.PgQueConfig{TickInterval: time.Hour, ConsumerName: b.consumer, NackDelay: time.Millisecond}
}

func (b *batchTrace) exec(sql string, args ...any) {
	b.t.Helper()
	_, err := testDB.Pool.Exec(b.ctx, sql, args...)
	require.NoError(b.t, err)
}

// state is the variables of the model as the committed rows have them.
func (b *batchTrace) state() tracelog.State {
	b.t.Helper()
	var limit int
	var paused bool
	require.NoError(b.t, testDB.Pool.QueryRow(b.ctx,
		`SELECT max_concurrency, paused FROM jobs WHERE id = $1`, b.job.ID).Scan(&limit, &paused))

	status, park := map[string]any{}, map[string]any{}
	retry, tries := map[string]any{}, map[string]any{"...": 0}
	for id, name := range b.names {
		var state, parked string
		require.NoError(b.t, testDB.Pool.QueryRow(b.ctx, `
			SELECT r.state,
			       CASE WHEN p.run_id IS NULL THEN 'none' WHEN p.released_at IS NULL THEN 'parked' ELSE 'released' END
			FROM runs r LEFT JOIN run_parked p ON p.run_id = r.id
			WHERE r.id = $1`, id).Scan(&state, &parked))
		status[name] = lo.Ternary(state == "completed", "done", state)
		park[name] = parked
		retry[name] = 0
	}
	events, err := unfinishedEvents(b.ctx, b.consumer)
	require.NoError(b.t, err)
	queued, batch := []any{}, []any{}
	returned := map[string]int{}
	for _, event := range events {
		name := b.names[event.RunID]
		switch event.Place {
		case eventQueued:
			queued = append(queued, name)
			tries[name] = event.Retry
		case eventInBatch:
			batch = append(batch, name)
		case eventRetried:
			returned[name]++
			retry[name] = returned[name]
		}
	}
	return tracelog.State{
		"status": status, "park": park, "queued": lo.Uniq(queued), "batch": lo.Uniq(batch),
		"retry": retry, "tries": tries, "limit": limit, "paused": paused,
	}
}

// step records one step with the rows as they are now, and no name for a line that only looks.
func (b *batchTrace) step(action string, params ...any) {
	b.t.Helper()
	line := traceLine{action: action, params: params, state: b.state()}
	b.lines = append(b.lines, line)
	line.addTo(b.t, &b.log)
}

// batchConsumer is one engine process. Each transaction of its claims is a step.
type batchConsumer struct {
	trace *batchTrace
	pool  *stagedPool
	queue *queue.PgQueQueue
	// running is how many runs the job had before the next claim transaction.
	running int
	// then runs once, right after the named transaction of this process committed.
	then map[claimStage]func()
}

func (b *batchTrace) process() *batchConsumer {
	b.t.Helper()
	p := &batchConsumer{trace: b, then: map[claimStage]func(){}}
	p.pool = &stagedPool{Pool: testDB.Pool, refused: map[claimStage]bool{}, committed: p.committed, failed: p.failed}
	p.queue = queue.NewPgQueQueue(p.pool, queue.NewPostgresRunWriter(testDB.Pool), b.config())
	return p
}

func (p *batchConsumer) committed(stage claimStage) {
	b := p.trace
	switch stage {
	case stageReceive:
		// A receive that found no event is no step. The line names none either when a later slice of the
		// batch follows, because taking one is not a statement.
		events, err := unfinishedEvents(b.ctx, b.consumer)
		require.NoError(b.t, err)
		if lo.ContainsBy(events, func(e readyEvent) bool { return e.Place == eventInBatch }) {
			b.step("Read")
		}
		p.running = b.active(b.t)
	case stageClaim:
		now := b.active(b.t)
		b.step(lo.Ternary(now > p.running, "ClaimSome", "ClaimNone"))
		p.running = now
	case stagePark:
		b.step("Park")
	case stageReturn:
		b.step("Return")
	case stageAck:
		b.step("Ack")
	}
	if then := p.then[stage]; then != nil {
		delete(p.then, stage)
		then()
		p.running = b.active(b.t)
	}
}

func (p *batchConsumer) failed(stage claimStage) {
	switch stage {
	case stagePark:
		p.trace.step("ParkFails")
	case stageReturn:
		p.trace.step("ReturnFails")
	case stageReceive, stageClaim, stageAck:
		// The process dies here, which kill records.
	}
	p.pool.refused[stage] = false
}

// claim claims up to n runs and requires the named ones.
func (p *batchConsumer) claim(n int, want ...string) {
	b := p.trace
	b.t.Helper()
	p.running = b.active(b.t)
	runs, err := p.queue.DequeueN(b.ctx, n)
	require.NoError(b.t, err)
	require.ElementsMatch(b.t, want, lo.Map(runs, func(run domain.JobRun, _ int) string { return b.names[run.ID] }))
}

// claimForAnother claims for a project that has no run, so every run of the slice is only not picked.
func (p *batchConsumer) claimForAnother() {
	b := p.trace
	b.t.Helper()
	p.running = b.active(b.t)
	runs, err := p.queue.DequeueNByProject(b.ctx, everyEvent, newID())
	require.NoError(b.t, err)
	require.Empty(b.t, runs)
}

func (b *batchTrace) end(i int) {
	b.t.Helper()
	b.finish(b.t, b.runs[i-1])
	b.step("Finish", b.names[b.runs[i-1]])
}

// redeliver sends the returned events whose delay has passed again. The checker finds the order.
func (b *batchTrace) redeliver(want int) {
	b.t.Helper()
	b.exec(`UPDATE pgque.retry_queue SET ev_retry_after = now() - interval '1 second'`)
	var moved int
	require.NoError(b.t, testDB.Pool.QueryRow(b.ctx, `SELECT queue_maint_retry_events()`).Scan(&moved))
	require.Equal(b.t, want, moved)
	b.step("")
}

func (b *batchTrace) pause() {
	b.t.Helper()
	require.NoError(b.t, b.st.PauseJob(b.ctx, testutil.AccessProjectScope(b.job.ProjectID), b.job.ID, "test"))
	b.step("Pause")
}

func (b *batchTrace) resume() {
	b.t.Helper()
	require.NoError(b.t, b.st.ResumeJob(b.ctx, testutil.AccessProjectScope(b.job.ProjectID), b.job.ID))
	b.step("Resume")
}

// TestConform_ReturnBatch holds the batch, the park, the return, the releases and the reconciler of
// ready events behind a limit to specs/returnbatch.
func TestConform_ReturnBatch(t *testing.T) {
	t.Run("TOOL-301 a slot freed between the claim and the park, and a death before the batch is finished", func(t *testing.T) {
		b := newBatchTrace(t, 1, 0, "", "", "")
		first := b.process()
		first.then[stageClaim] = func() { b.end(1) }
		first.claim(everyEvent, "r1")

		// The park found room, so the other events are still in the memory of the process. It dies, and
		// the next one reads the batch again.
		b.step("Crash")
		next := b.process()
		next.claim(everyEvent, "r2")
		b.pause()
		b.end(2)
		b.resume()
		next.claim(everyEvent, "r3")
		b.end(3)
		tracelog.Conform(t, &b.log, batchModel("ReturnBatch"))
	})

	t.Run("TOOL-301 claims of one run take the batch slice by slice", func(t *testing.T) {
		b := newBatchTrace(t, 1, 0, "", "", "")
		p := b.process()
		p.claim(1, "r1")
		b.end(1)
		p.claim(1, "r2")
		p.claim(1)
		b.end(2)
		p.claim(1, "r3")
		tracelog.Conform(t, &b.log, batchModel("ReturnBatch"))
	})

	t.Run("TOOL-301 a park that fails leaves the runs to the next claim", func(t *testing.T) {
		b := newBatchTrace(t, 1, 0, "", "", "")
		p := b.process()
		p.pool.refused[stagePark] = true
		p.claim(everyEvent, "r1")
		p.claim(everyEvent)
		b.end(1)
		p.claim(everyEvent, "r2")
		tracelog.Conform(t, &b.log, batchModel("ReturnBatch"))

		// The same run with a slot that stays free while two runs wait for it.
		stuck := b.lines[:0:0]
		for _, line := range b.lines {
			stuck = append(stuck, line)
			if line.action == "Finish" {
				break
			}
		}
		requireRefused(t, withLastLine(t, stuck, func(state tracelog.State) {
			state["park"] = map[string]any{"r1": "none", "r2": "parked", "r3": "parked"}
			state["queued"] = []any{}
		}), batchModel("ReturnBatch"))
	})

	t.Run("TOOL-301 events that were not picked are returned, redelivered once and then sent by the reconciler", func(t *testing.T) {
		b := newBatchTrace(t, 1, 0, "", "", "")
		p := b.process()
		p.claimForAnother()
		// The same run with one event left out of the return, and the batch finished all the same.
		lose := func(state tracelog.State) { state["retry"] = map[string]any{"r1": 1, "r2": 0, "r3": 1} }
		last := len(b.lines) - 1
		require.Equal(t, "Return", b.lines[last-1].action)
		tracelog.Conform(t, withLastLine(t, b.lines[:last], lose), batchModel("ReturnBatch"))
		requireRefused(t, withLastLine(t, append(changeLast(b.lines[:last], lose), b.lines[last]), lose), batchModel("ReturnBatch"))

		b.redeliver(3)
		p.claimForAnother()
		b.redeliver(0)
		require.EqualValues(t, 3, b.reconcileAged(t))
		b.step("")
		p.claim(everyEvent, "r1")
		reconciled := batchModel("ReturnBatch")
		reconciled.Hidden = 3
		tracelog.Conform(t, &b.log, reconciled)
	})

	t.Run("TOOL-301 a return that fails leaves the runs to the reconciler", func(t *testing.T) {
		b := newBatchTrace(t, 1, 0, "", "", "")
		p := b.process()
		p.pool.refused[stageReturn] = true
		p.claimForAnother()
		require.EqualValues(t, 3, b.reconcileAged(t))
		b.step("")
		p.claim(everyEvent, "r1")
		reconciled := batchModel("ReturnBatch")
		reconciled.Hidden = 3
		tracelog.Conform(t, &b.log, reconciled)
	})

	t.Run("TOOL-301 a key limit parks one run beside a free slot, and a raised limit releases no run of a full key", func(t *testing.T) {
		b := newBatchTrace(t, 2, 1, "k", "k", "")
		p := b.process()
		p.claim(everyEvent, "r1", "r3")
		b.setLimits(t, 3, 1)
		b.step("RaiseLimit")
		b.end(3)
		b.end(1)
		p.claim(everyEvent, "r2")
		tracelog.Conform(t, &b.log, batchModel("ReturnBatchKeys"))
	})

	t.Run("TOOL-301 a released run that is canceled leaves its room to the sweep", func(t *testing.T) {
		b := newBatchTrace(t, 1, 0, "", "", "")
		p := b.process()
		p.claim(everyEvent, "r1")
		b.end(1)
		canceled, err := b.st.BulkCancelRuns(b.ctx, b.runs[1:2], time.Now(), "test")
		require.NoError(t, err)
		require.Len(t, canceled, 1)
		b.step("Cancel", "r2")
		swept, err := b.q.ReleaseParkedRuns(b.ctx, 100)
		require.NoError(t, err)
		require.EqualValues(t, 1, swept)
		b.step("SweepParked")
		p.claim(everyEvent, "r3")
		tracelog.Conform(t, &b.log, batchModel("ReturnBatchCancel"))
	})
}
