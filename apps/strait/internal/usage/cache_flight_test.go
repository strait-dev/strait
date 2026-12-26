package usage

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

// A caller that gives up must not fail the callers that joined its count.
func TestAbandonedCountAnswersTheOthers_USE131(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		counts := NewCounts(NewMemoryCache(nil), time.Minute)
		read := func(ctx context.Context) (int64, error) {
			select {
			case <-time.After(time.Second):
				return 4, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		w := WindowAt(PeriodDay, fixedNow)
		leaving, leave := context.WithCancel(t.Context())
		wg := tasks.New(t)
		wg.Go(func() { _, _ = counts.Used(leaving, "p1", MeterRuns, w, read) })
		synctest.Wait()
		const followers = 8
		errs, used := make([]error, followers), make([]int64, followers)
		for i := range followers {
			wg.Go(func() { used[i], errs[i] = counts.Used(t.Context(), "p1", MeterRuns, w, read) })
		}
		synctest.Wait()

		leave()
		wg.Wait()

		for i := range followers {
			require.NoError(t, errs[i], "a caller that did not give up")
			assert.EqualValues(t, 4, used[i])
		}
	})
}

// A count that never answers must not hold its callers for ever.
func TestSharedCountHasALimit_USE131(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		counts := NewCounts(NewMemoryCache(nil), time.Minute)
		start := time.Now()
		_, err := counts.Used(t.Context(), "p1", MeterRuns, WindowAt(PeriodDay, fixedNow), func(ctx context.Context) (int64, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, countLoadTimeout, time.Since(start))
	})
}
