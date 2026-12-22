//go:build integration

package workers

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// slowRoundTrips makes each round trip to Postgres take 5 ms longer, and counts them.
type slowRoundTrips struct{ count atomic.Int64 }

func (s *slowRoundTrips) wait(ctx context.Context) context.Context {
	s.count.Add(1)
	time.Sleep(5 * time.Millisecond)
	return ctx
}

func (s *slowRoundTrips) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return s.wait(ctx)
}
func (s *slowRoundTrips) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// A statement in the scope of a project is a batch: it names the project first.
func (s *slowRoundTrips) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return s.wait(ctx)
}
func (s *slowRoundTrips) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (s *slowRoundTrips) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

// BenchmarkResultsOfOneStream measures how long the results of one worker with 256 slots take to reach the
// dispatches that wait for them, when they arrive together and each statement takes 5 ms more.
func BenchmarkResultsOfOneStream(b *testing.B) {
	const slots = 256
	ctx := context.Background()
	require.NoError(b, grpcTestEnv.Clean(ctx))
	slow := &slowRoundTrips{}
	pool, err := grpcTestEnv.DB.TracedPool(ctx, slow)
	require.NoError(b, err)
	b.Cleanup(pool.Close)

	direct := store.New(grpcTestEnv.DB.Pool)
	projectID := testutil.ID("results-bench")
	worker := makeWorker("results-worker", projectID, testutil.ID("results-key"), []string{"default"}, slots)
	require.NoError(b, direct.RegisterWorker(ctx, workerRow(*worker, "")))

	svc := newIntegrationService(store.New(pool), &noopPublisher{})
	require.NoError(b, svc.registry.Register(worker))
	streamCtx, cancel := context.WithCancel(ctx)
	stream := newUnitWorkerStream(streamCtx)
	loops := tasks.New(b)
	svc.startWorkerRecvLoop(streamCtx, &streamHandlerGate{}, loops, make(chan error, 8), stream, worker.WorkerID, projectID, newWorkerStreamGuard(nil))
	b.Cleanup(loops.Wait)
	b.Cleanup(cancel)

	slow.count.Store(0)
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		messages := make([]*workerv1.WorkerMessage, slots)
		waiting := make([]chan *taskAnswer, slots)
		for i := range slots {
			runID, taskID := uuid.NewString(), uuid.NewString()
			require.NoError(b, direct.CreateWorkerTask(ctx, &domain.WorkerTask{
				ID: taskID, WorkerID: worker.WorkerID, RunID: runID, ProjectID: projectID, Attempt: 1, Status: domain.WorkerTaskStatusAssigned,
			}))
			waiting[i], _ = svc.resultChannels.tryRegister(runID, projectID, worker.WorkerID, taskID, 1)
			messages[i] = taskResultMessage(assignedTaskResult(runID, taskID, "success"))
		}
		b.StartTimer()

		for _, message := range messages {
			stream.recvCh <- message
		}
		for _, answered := range waiting {
			select {
			case <-answered:
			case <-time.After(30 * time.Second):
				require.FailNow(b, "a result did not reach its dispatch")
			}
		}
	}
	b.ReportMetric(float64(b.Elapsed().Milliseconds())/float64(b.N), "ms/256-results")
	b.ReportMetric(float64(slow.count.Load())/float64(b.N*slots), "round-trips/result")
	b.ReportMetric(float64(b.N*slots)/b.Elapsed().Seconds(), "results/s")
}
