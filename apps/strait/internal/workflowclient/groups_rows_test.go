package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An all of no items returns an empty list at once, with no save and no other call to Strait, and still takes its
// counter, so a group of the same name after it keeps the key it has when the first one has items.
func TestAll_WFL127_NoItemsReturnsAnEmptyList(t *testing.T) {
	t.Parallel()
	transport := &memTransport{answer: savedAll}
	var settled []Settled
	var allErr error
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		settled, allErr = c.All("fan", nil)
		if allErr != nil {
			return nil, allErr
		}
		_, err := c.All("fan", Items(func(c *Context) (any, error) {
			return c.Run("work", func(context.Context, StepInfo) (any, error) { return 1, nil })
		}))
		return len(settled), err
	}
	out := Execute(t.Context(), testCall(), workflow, Env{Transport: transport}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	require.NoError(t, allErr)
	assert.NotNil(t, settled)
	assert.Empty(t, settled)
	assert.JSONEq(t, `0`, string(out.Output))
	saves := transport.saved()
	require.Len(t, saves, 1, "only the step of the second group is saved")
	var req SaveRequest
	require.NoError(t, decode(saves[0], &req))
	assert.Equal(t, "fan:1:0", req.Steps[0].Branch, "the empty group took counter 0")

	t.Run("WFL-127 a race of no branches is still refused", func(t *testing.T) {
		t.Parallel()
		var raceErr error
		out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
			_, _, raceErr = c.Race("first", nil)
			return nil, raceErr
		}, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
		assert.Equal(t, OutcomeFailed, out.Outcome)
		typed, ok := errors.AsType[*Error](raceErr)
		require.True(t, ok, "%v", raceErr)
		assert.Equal(t, TypeInvalidStep, typed.Type)
	})
}

// A concurrency of 0 or less is an invalid argument: All refuses it before it saves or runs anything.
func TestAll_WFL131_ConcurrencyBelowOneIsRefused(t *testing.T) {
	t.Parallel()
	for _, n := range []int{0, -1} {
		t.Run("WFL-131 concurrency "+strconv.Itoa(n), func(t *testing.T) {
			t.Parallel()
			transport := &memTransport{answer: savedAll}
			ran := false
			var allErr error
			out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
				_, allErr = c.All("fan", Items(func(c *Context) (any, error) {
					ran = true
					return c.Run("work", func(context.Context, StepInfo) (any, error) { return 1, nil })
				}), Concurrency(n))
				return nil, allErr
			}, Env{Transport: transport}, time.Now())
			assert.Equal(t, OutcomeFailed, out.Outcome)
			typed, ok := errors.AsType[*Error](allErr)
			require.True(t, ok, "%v", allErr)
			assert.Equal(t, TypeInvalidStep, typed.Type)
			assert.False(t, ran, "no branch ran")
			assert.Empty(t, transport.saved(), "nothing was sent")
		})
	}
}

// A concurrency above the number of items is no limit: every branch starts at once, which the test sees because
// each branch waits until all of them have started.
func TestAll_WFL130_ConcurrencyAboveTheItemsStartsAll(t *testing.T) {
	t.Parallel()
	const items = 3
	var started sync.WaitGroup
	started.Add(items)
	allStarted := make(chan struct{})
	go func() {
		started.Wait()
		close(allStarted)
	}()
	branch := func(i int) func(*Context) (any, error) {
		return func(c *Context) (any, error) {
			return c.Run("work", func(context.Context, StepInfo) (any, error) {
				started.Done()
				select {
				case <-allStarted:
					return i, nil
				case <-time.After(5 * time.Second):
					return nil, errors.New("not every branch started")
				}
			})
		}
	}
	var settled []Settled
	out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
		var err error
		settled, err = c.All("fan", Items(branch(0), branch(1), branch(2)), Concurrency(10))
		return nil, err
	}, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	require.Len(t, settled, items)
	for i, s := range settled {
		require.NoError(t, s.Err, "WFL-130 branch %d", i)
		assert.Equal(t, strconv.Itoa(i), string(s.Value))
	}
}

// When the run is canceled while branches run, the next save is answered run_ended: the call ends stopped at once,
// and every branch that still runs gets a cancel through the context of its step.
func TestAll_WFL139_CancelOfTheRunReachesEveryBranch(t *testing.T) {
	t.Parallel()
	const items = 3
	var waiting sync.WaitGroup
	waiting.Add(items - 1)
	ready := make(chan struct{})
	go func() {
		waiting.Wait()
		close(ready)
	}()
	canceled := make(chan int, items)
	transport := &memTransport{answer: func(int, []byte) (int, []byte) {
		return http.StatusGone, errorJSON("run_ended")
	}}
	branch := func(i int) func(*Context) (any, error) {
		return func(c *Context) (any, error) {
			return c.Run("work", func(ctx context.Context, _ StepInfo) (any, error) {
				if i == 0 {
					// The first branch ends once the others run, and its save finds the run canceled.
					<-ready
					return 0, nil
				}
				waiting.Done()
				select {
				case <-ctx.Done():
					canceled <- i
					return nil, ctx.Err()
				case <-time.After(5 * time.Second):
					return nil, errors.New("no cancel")
				}
			})
		}
	}
	started := time.Now()
	out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
		_, err := c.All("fan", Items(branch(0), branch(1), branch(2)))
		return nil, err
	}, Env{Transport: transport}, started)
	assert.Equal(t, OutcomeStopped, out.Outcome)
	assert.Less(t, time.Since(started), 2*time.Second, "WFL-139 the call ends at once")
	var got []int
	for range items - 1 {
		select {
		case i := <-canceled:
			got = append(got, i)
		case <-time.After(5 * time.Second):
		}
	}
	assert.ElementsMatch(t, []int{1, 2}, got, "WFL-139 every running branch got a cancel")
}

// A replay over a completed sleep returns at once: the sleep is not saved or waited for again, and the code goes on
// to its next step.
func TestSleep_WFL069_ReplayPastACompletedSleep(t *testing.T) {
	t.Parallel()
	transport := &memTransport{answer: savedAll}
	call := testCall(Row{Name: "nap", Type: "sleep", State: stateCompleted})
	started := time.Now()
	out := Execute(t.Context(), call, func(c *Context, _ jsontext.Value) (any, error) {
		if err := c.Sleep("nap", 24*time.Hour); err != nil {
			return nil, err
		}
		return c.Run("after", func(context.Context, StepInfo) (any, error) { return "woke", nil })
	}, Env{Transport: transport}, started)
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	assert.Less(t, time.Since(started), time.Second)
	saves := transport.saved()
	require.Len(t, saves, 1)
	var req SaveRequest
	require.NoError(t, decode(saves[0], &req))
	require.Len(t, req.Steps, 1)
	assert.Equal(t, "after", req.Steps[0].Name, "the sleep is not saved again")
	assert.JSONEq(t, `"woke"`, string(out.Output))
}
