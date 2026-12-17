//go:build integration

package pipelines_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// sqlLog keeps the text of every statement a pool sends, so that a count that goes over its budget
// says which statements it was made of.
type sqlLog struct {
	testutil.RoundTrips
	texts []string
}

func (l *sqlLog) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	l.texts = append(l.texts, data.SQL)
	return l.RoundTrips.TraceQueryStart(ctx, conn, data)
}

func (l *sqlLog) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	l.texts = append(l.texts, data.SQL)
	l.RoundTrips.TraceBatchQuery(ctx, conn, data)
}

func (l *sqlLog) summary() string {
	var b strings.Builder
	for _, text := range l.texts {
		flat := strings.Join(strings.Fields(text), " ")
		b.WriteString("\n  ")
		b.WriteString(flat[:min(90, len(flat))])
	}
	return b.String()
}

func (l *sqlLog) reset() {
	l.Reset()
	l.texts = nil
}

// chainEnds are the most statements the engine and the callback may send, with the transactions
// they open, for the ends of the two job runs of a chain of two steps: the end of the first run
// starts the second job run, and the end of the second completes the pipeline run. They are the
// hand-off the load scenario 08 repeats for every chain. A new statement on this path is paid on
// every chained run, so a count over its budget is a regression to fix or to account for.
const (
	chainTriggerStatements  = 10
	chainFirstEndStatements = 7
	chainLastEndStatements  = 9
)

func TestChainedRunStatements(t *testing.T) {
	t.Run("PIPE-261 the end of each job run of a chain of two steps stays within its statement budget", func(t *testing.T) {
		ctx := context.Background()
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("second", "first"))

		counter := &sqlLog{}
		pool, err := s.db.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		queries := store.New(pool)
		q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "chain-statements"})
		engine, callback := newPipelineStack(queries, q, slog.New(slog.DiscardHandler))

		end := func(run *domain.PipelineRun, ref string) {
			t.Helper()
			step := s.step(t, run.ID, ref)
			require.Equal(t, domain.StepRunning, step.Status, ref)
			counter.reset()
			require.NoError(t, callback.OnJobRunTerminal(ctx, &domain.JobRun{
				ID: step.JobRunID, JobID: s.jobID, ProjectID: s.project, PipelineStepRunID: step.ID,
				Status: domain.RunStateCompleted,
			}))
		}

		// The first enqueue creates the queue route, which every later one reuses.
		warm := s.run(t, jobStep("first"), jobStep("second", "first"))
		end(warm, "first")

		// A trigger of a pipeline that the caller read starts its first step in one transaction.
		scope, err := store.NewProjectScope(s.project)
		require.NoError(t, err)
		loaded, err := queries.GetPipelineScoped(ctx, scope, run.PipelineID)
		require.NoError(t, err)
		require.True(t, loaded.NoCanary, "a pipeline with no canary says so")
		counter.reset()
		triggered, err := engine.TriggerLoadedPipeline(ctx, loaded, s.project, nil, domain.TriggerManual, nil, nil)
		require.NoError(t, err)
		trigger := counter.Statements()
		assert.LessOrEqual(t, trigger, int64(chainTriggerStatements), "the trigger:%s", counter.summary())
		assert.NotEmpty(t, triggered.ID)

		end(run, "first")
		first := counter.Statements()
		assert.LessOrEqual(t, first, int64(chainFirstEndStatements), "the end of the first job run:%s", counter.summary())
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "second").Status, "the second step started")
		assert.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "second").ID), "the second job run exists once")

		end(run, "second")
		last := counter.Statements()
		assert.LessOrEqual(t, last, int64(chainLastEndStatements), "the end of the last job run:%s", counter.summary())
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
		t.Logf("statements: trigger %d, first end %d, last end %d", trigger, first, last)
	})
}
