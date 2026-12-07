package scheduler

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type canaryEvaluatorFake struct {
	calls int
	err   error
}

func (f *canaryEvaluatorFake) Evaluate(context.Context) error {
	f.calls++
	return f.err
}

func TestCanaryEvaluatorComponent(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-224 the scheduler evaluates canaries on every tick, after a failed one too", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			evaluator := &canaryEvaluatorFake{err: errors.New("database is away")}
			s := &Scheduler{}
			WithCanaryEvaluator(evaluator)(s)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer close(done)
				s.runCanaryEvaluator(ctx)
			}()

			time.Sleep(3*canaryEvaluationInterval + time.Second)
			cancel()
			<-done

			assert.Equal(t, 3, evaluator.calls)
		})
	})

	t.Run("RUNS-224 the component is registered only with an evaluator", func(t *testing.T) {
		t.Parallel()
		build := func(opts ...SchedulerOption) *Scheduler {
			store := &mockSchedulerStore{
				cron:   &mockCronStore{},
				poller: &mockPollerStore{},
				reaper: &mockReaperStore{},
				index:  &mockIndexMaintenanceStore{},
			}
			return New(context.Background(), testSchedulerConfig(), store, &mockQueue{}, nil, nil, opts...)
		}
		without, with := build(), build(WithCanaryEvaluator(&canaryEvaluatorFake{}))
		require.NotEmpty(t, schedulerComponentNames(without.components()))

		assert.NotContains(t, schedulerComponentNames(without.components()), "canary_evaluator")
		assert.Contains(t, schedulerComponentNames(with.components()), "canary_evaluator")
	})
}
