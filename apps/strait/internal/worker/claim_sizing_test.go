package worker

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// claimLog is a queue that holds left runs, whose every claim takes a few milliseconds, as one of the
// database does, and that notes the size of each.
type claimLog struct {
	mockExecQueue

	left  int
	sizes []int
}

func newClaimLog(left int) *claimLog {
	q := &claimLog{left: left}
	q.dequeueNFn = func(_ context.Context, n int) ([]domain.JobRun, error) {
		time.Sleep(3 * time.Millisecond)
		runs := make([]domain.JobRun, min(n, q.left))
		for i := range runs {
			runs[i] = *testRun(1)
			runs[i].ID = fmt.Sprintf("run-%d-%d", len(q.sizes), i)
		}
		q.left -= len(runs)
		q.sizes = append(q.sizes, len(runs))
		return runs, nil
	}
	return q
}

// runClaimLog runs an executor on q, whose every call takes callTime on average, for the given time after one wake.
func runClaimLog(t *testing.T, q *claimLog, slots int, callTime, lasts time.Duration) {
	t.Helper()
	random := rand.New(rand.NewPCG(1, 2))
	spread := make(chan time.Duration, slots)
	wake := make(chan struct{}, 1)
	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey: testRunTokenKey, Pool: NewPool(slots), Queue: q, Store: &mockExecutorStore{}, Wake: wake,
		WakePollGap: 40 * time.Millisecond, MaxDequeueBatchSize: 50,
		PollInterval: time.Hour, HeartbeatInterval: time.Hour, QueueSnapshotter: staticStrategySnapshotter{},
	})
	exec.Use(func(ExecutionHandler) ExecutionHandler {
		return func(context.Context, *ExecutionContext) { time.Sleep(<-spread) }
	})
	ctx, cancel := context.WithCancel(context.Background())
	group := tasks.New(t)
	group.Go(func() { exec.Run(ctx) })
	group.Go(func() {
		for {
			select {
			case spread <- time.Duration(float64(callTime) * (0.5 + random.Float64())):
			case <-ctx.Done():
				close(spread)
				return
			}
		}
	})
	wake <- struct{}{}
	time.Sleep(lasts)
	cancel()
	require.NoError(t, exec.pool.Shutdown(context.Background()))
	require.NoError(t, exec.Shutdown(context.Background()))
	group.Wait()
}

func TestExecutor_BacklogClaimsAreGathered(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-418 a backlog is claimed in groups and keeps the slots full", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			const slots, callTime, lasts = 100, 100 * time.Millisecond, 2 * time.Second
			q := newClaimLog(1_000_000)
			runClaimLog(t, q, slots, callTime, lasts)

			claimed := lo.Sum(q.sizes)
			ideal := slots * int(lasts/callTime)
			t.Logf("%d claims of %.1f runs on average, %d runs of %d that full slots could take: %v",
				len(q.sizes), float64(claimed)/float64(len(q.sizes)), claimed, ideal, lo.CountValues(q.sizes))
			assert.GreaterOrEqual(t, claimed/len(q.sizes), 8, "a claim for each finished run costs a commit for each")
			assert.Greater(t, claimed, ideal*85/100, "the wait must not leave slots empty")
		})
	})

	t.Run("RUNS-418 one slot never waits for another", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			q := newClaimLog(1_000_000)
			runClaimLog(t, q, 1, 10*time.Millisecond, time.Second)
			assert.Greater(t, lo.Sum(q.sizes), 65, "a run of 10 ms and a claim of 3 ms, one after the other")
		})
	})
}

func TestExecutor_LoneRunIsOneClaim(t *testing.T) {
	t.Parallel()
	t.Run("RUNS-418 one run on a process without workers causes no second claim", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			q := newClaimLog(1)
			runClaimLog(t, q, 100, 10*time.Millisecond, time.Second)
			assert.Equal(t, []int{1}, q.sizes)
		})
	})
}
