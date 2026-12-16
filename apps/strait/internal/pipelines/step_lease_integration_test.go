//go:build integration

package pipelines_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// bucketTrace counts the statements on a project's rate limit bucket, apart by whether they ran
// inside a transaction: there the bucket row stays locked until the commit.
type bucketTrace struct {
	mu          sync.Mutex
	open        map[*pgx.Conn]bool
	inTx, outTx int
}

func (b *bucketTrace) see(conn *pgx.Conn, sql string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.open == nil {
		b.open = map[*pgx.Conn]bool{}
	}
	switch strings.ToLower(strings.TrimSpace(sql)) {
	case "begin":
		b.open[conn] = true
	case "commit", "rollback":
		delete(b.open, conn)
	}
	if !strings.Contains(sql, "project_rate_limits") {
		return
	}
	if b.open[conn] {
		b.inTx++
	} else {
		b.outTx++
	}
}

func (b *bucketTrace) counts() (inTx, outTx int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inTx, b.outTx
}

func (b *bucketTrace) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	b.see(conn, data.SQL)
	return ctx
}

func (b *bucketTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (b *bucketTrace) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

func (b *bucketTrace) TraceBatchQuery(_ context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	b.see(conn, data.SQL)
}

func (b *bucketTrace) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// newLeasedStack is newTimerStack over a queue that limits the project's rate with a bucket, as a
// server does, on a pool whose bucket statements are traced.
func newLeasedStack(t *testing.T, leaseSize int) (*timerStack, *bucketTrace) {
	t.Helper()
	ctx := context.Background()
	db := pipelineTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	trace := &bucketTrace{}
	pool, err := db.TracedPool(ctx, trace)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	s := &timerStack{db: db, queries: store.New(pool), project: testutil.ID("leases")}
	require.NoError(t, s.queries.CreateProject(ctx, &domain.Project{ID: s.project, OrgID: testutil.ID("leases-org"), Name: "leases"}))
	s.jobID = testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project}).ID

	bucket := queue.NewBackpressure(pool, queue.BackpressureConfig{
		DefaultMaxTokens: 10000, DefaultRefillPerSec: 0, LocalLeaseSize: leaseSize,
	}, true)
	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool, queue.WithBackpressureController(bucket)),
		queue.PgQueConfig{ConsumerName: "leases"})
	s.queue = q
	s.engine, s.callback = newPipelineStack(s.queries, q, slog.New(slog.DiscardHandler))
	return s, trace
}

// A transition that takes a token from its project's bucket row locks the row until it commits,
// and every other transition of the project waits behind it. A step end tops the lease of its
// project up before it begins and spends tokens from it, so no statement of its transaction
// touches the row, however many steps it ends.
func TestConform_StepEndTakesNoTokenInItsTransaction(t *testing.T) {
	ctx := context.Background()
	s, trace := newLeasedStack(t, 16)

	const length = 40
	steps := make([]domain.PipelineStep, length)
	for i := range steps {
		steps[i] = jobStep(fmt.Sprintf("s%02d", i))
		if i > 0 {
			steps[i].DependsOn = []string{fmt.Sprintf("s%02d", i-1)}
		}
	}
	run := s.run(t, steps...)
	engineInTx, _ := trace.counts()

	for i := range length - 1 {
		step := s.step(t, run.ID, fmt.Sprintf("s%02d", i))
		require.Equal(t, domain.StepRunning, step.Status, "step %d started", i)
		require.NoError(t, s.endStep(ctx, step, domain.RunStateCompleted, nil))
	}

	inTx, outTx := trace.counts()
	assert.Equal(t, engineInTx, inTx, "the trigger took its lease in its transaction and no step end took a token there")
	assert.Positive(t, outTx, "the lease was topped up outside a transaction")
	assert.Less(t, outTx, length/4, "one lease of 16 serves many step ends")
}

// The steps a root makes ready are created together, in one batch, and the batch spends the lease
// like the single runs do: no statement of the step end's transaction touches the bucket row.
func TestConform_StepEndOfARootTakesItsBatchFromTheLease(t *testing.T) {
	ctx := context.Background()
	s, trace := newLeasedStack(t, 16)

	const width, runs = 4, 8
	roots := make([]*domain.PipelineRun, runs)
	for i := range roots {
		steps := append(make([]domain.PipelineStep, 0, 1+width), jobStep("root"))
		for c := range width {
			steps = append(steps, jobStep(fmt.Sprintf("c%d", c), "root"))
		}
		roots[i] = s.run(t, steps...)
	}
	inTxBefore, outTxBefore := trace.counts()

	for _, run := range roots {
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "root"), domain.RunStateCompleted, nil))
		for c := range width {
			assert.Equal(t, domain.StepRunning, s.step(t, run.ID, fmt.Sprintf("c%d", c)).Status)
		}
	}

	inTx, outTx := trace.counts()
	assert.Equal(t, inTxBefore, inTx, "no root end took tokens from the bucket row inside its transaction")
	assert.Positive(t, outTx-outTxBefore, "the lease was topped up outside a transaction")
}
