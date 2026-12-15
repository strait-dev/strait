package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A host that ends a call after a short time must get an answer before that: the budget stops new
// steps, the step that runs is saved, and the call answers continue so that the next call goes on.
func TestExecute_DISP151_BudgetEndsTheCallBeforeTheHostLimit(t *testing.T) {
	t.Parallel()
	transport := &memTransport{answer: savedAll}
	call := testCall()
	call.BudgetMS = 50
	var ran []string
	var mu sync.Mutex
	step := func(name string, d time.Duration) StepFunc {
		return func(context.Context, StepInfo) (any, error) {
			mu.Lock()
			ran = append(ran, name)
			mu.Unlock()
			time.Sleep(d)
			return name, nil
		}
	}
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		for i := range 100 {
			if _, err := c.Run("work-"+strconv.Itoa(i), step(strconv.Itoa(i), 20*time.Millisecond)); err != nil {
				return nil, err
			}
		}
		return "done", nil
	}
	started := time.Now()
	outcome := Execute(t.Context(), call, workflow, Env{Transport: transport}, started)
	took := time.Since(started)

	assert.Equal(t, OutcomeContinue, outcome.Outcome)
	assert.Less(t, took, time.Second, "the call answers soon after its budget")
	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, ran)
	assert.Less(t, len(ran), 100)
	assert.Len(t, transport.saved(), len(ran), "every step that ran is saved")
	assert.Equal(t, len(ran), *outcome.Met)
}

// The rules of a request: the first save goes alone, at most 8 are without an answer, a request has
// 1 to 100 steps and never mixes waits that open with steps that ended.
func TestExecute_SavesKeepTheRulesOfARequest(t *testing.T) {
	t.Parallel()
	var firstDone atomic.Bool
	var otherBeforeFirst atomic.Int32
	transport := &memTransport{}
	transport.answer = func(n int, body []byte) (int, []byte) {
		if n > 1 && !firstDone.Load() {
			otherBeforeFirst.Add(1)
		}
		time.Sleep(20 * time.Millisecond)
		if n == 1 {
			firstDone.Store(true)
		}
		return savedAll(n, body)
	}
	call := testCall()
	branch := func(i int) func(*Context) (any, error) {
		return func(c *Context) (any, error) {
			if i%3 == 0 {
				// A wait that resolves at once is a save of a wait.
				return nil, c.Sleep("nap", 0)
			}
			return c.Run("work", func(context.Context, StepInfo) (any, error) { return i, nil })
		}
	}
	fns := make([]func(*Context) (any, error), 150)
	for i := range fns {
		fns[i] = branch(i)
	}
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		_, err := c.All("many", Items(fns...))
		return nil, err
	}
	outcome := Execute(t.Context(), call, workflow, Env{Transport: transport}, time.Now())

	assert.Equal(t, OutcomeWaiting, outcome.Outcome, "the sleeps stay open")
	assert.Zero(t, otherBeforeFirst.Load(), "no save is sent before the first one has its answer")
	transport.mu.Lock()
	most := transport.most
	transport.mu.Unlock()
	assert.LessOrEqual(t, most, maxSavesInFlight)
	steps := 0
	for i, body := range transport.saved() {
		var request SaveRequest
		require.NoError(t, decode(body, &request))
		assert.NotEmpty(t, request.Steps)
		assert.LessOrEqual(t, len(request.Steps), maxSaveSteps)
		assert.LessOrEqual(t, len(body), maxSaveBytes)
		assert.False(t, mixed(request.Steps), "request %d mixes waits and ended steps", i+1)
		assert.Equal(t, i == 0, request.Met != nil, "only the first save carries met")
		steps += len(request.Steps)
	}
	assert.Equal(t, 150, steps, "each step is saved once")
}

func TestExecute_SaveIsSentAgainUntilTheTimeoutThenTheCallStops(t *testing.T) {
	t.Parallel()
	transport := &memTransport{answer: func(int, []byte) (int, []byte) {
		return http.StatusServiceUnavailable, errorJSON("service_unavailable")
	}}
	call := testCall()
	call.TimeoutMS = 700
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		return c.Run("a", func(context.Context, StepInfo) (any, error) { return 1, nil })
	}
	outcome := Execute(t.Context(), call, workflow, Env{Transport: transport}, time.Now())
	assert.Equal(t, OutcomeStopped, outcome.Outcome)
	requests := transport.saved()
	require.Greater(t, len(requests), 1)
	for _, request := range requests[1:] {
		assert.Equal(t, string(requests[0]), string(request), "the same bytes are sent again")
	}
}

func TestExecute_RetryAfterOfStraitIsKept(t *testing.T) {
	t.Parallel()
	var at []time.Time
	var mu sync.Mutex
	transport := &memTransport{answer: func(n int, body []byte) (int, []byte) {
		mu.Lock()
		at = append(at, time.Now())
		mu.Unlock()
		if n == 1 {
			return http.StatusTooManyRequests, []byte(`{"error":{"code":"rate_limited","message":"slow down","retry_after_ms":300}}`)
		}
		return savedAll(n, body)
	}}
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		return c.Run("a", func(context.Context, StepInfo) (any, error) { return 1, nil })
	}
	outcome := Execute(t.Context(), testCall(), workflow, Env{Transport: transport}, time.Now())
	require.Equal(t, OutcomeCompleted, outcome.Outcome)
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, at, 2)
	assert.GreaterOrEqual(t, at[1].Sub(at[0]), 300*time.Millisecond)
}

// A save answer with more resolved waits than fit is read on before any branch goes on.
func TestExecute_MoreResolvedWaitsAreReadBeforeGoingOn(t *testing.T) {
	t.Parallel()
	var pageQuery url.Values
	transport := &memTransport{}
	transport.answer = func(n int, body []byte) (int, []byte) {
		var request SaveRequest
		_ = decode(body, &request)
		reply := SaveReply{Saved: make([]SavedStep, len(request.Steps))}
		for i, step := range request.Steps {
			reply.Saved[i] = SavedStep{Fresh: true, State: step.State}
		}
		if n == 2 {
			reply.More, reply.Seen = true, 1
		}
		out, _ := encode(&reply)
		return http.StatusOK, out
	}
	transport.pages = func(query url.Values) *Page {
		pageQuery = query
		return &Page{Steps: []Row{{Branch: "both:0:0", Name: "nap", Type: typeSleep, State: stateCompleted}}, Seen: 2}
	}
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		_, err := c.All("both", Items(
			func(c *Context) (any, error) { return "slept", c.Sleep("nap", time.Hour) },
			func(c *Context) (any, error) {
				return c.Run("work", func(context.Context, StepInfo) (any, error) {
					time.Sleep(50 * time.Millisecond)
					return 1, nil
				})
			},
		))
		return "done", err
	}
	outcome := Execute(t.Context(), testCall(), workflow, Env{Transport: transport}, time.Now())
	assert.Equal(t, OutcomeCompleted, outcome.Outcome, "the wait resolved through the page and the call went on")
	assert.Equal(t, "1", pageQuery.Get("seen"))
}

func TestExecute_PanicInAStepIsAFailedTry(t *testing.T) {
	t.Parallel()
	transport := &memTransport{answer: func(_ int, body []byte) (int, []byte) {
		var request SaveRequest
		_ = decode(body, &request)
		out, _ := encode(&SaveReply{Saved: []SavedStep{{Fresh: true, State: request.Steps[0].State}}})
		return http.StatusOK, out
	}}
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		return c.Run("a", func(context.Context, StepInfo) (any, error) { panic("boom") })
	}
	outcome := Execute(t.Context(), testCall(), workflow, Env{Transport: transport}, time.Now())
	require.Equal(t, OutcomeFailed, outcome.Outcome)
	assert.Equal(t, Key("", "a", 0), outcome.Step)
	assert.Contains(t, outcome.Error.Message, "panic: boom")
	var request SaveRequest
	require.NoError(t, decode(transport.saved()[0], &request))
	assert.Equal(t, stateFailed, request.Steps[0].State)
}

func TestExecute_TimeoutOfTheCallStopsIt(t *testing.T) {
	t.Parallel()
	transport := &memTransport{answer: savedAll}
	call := testCall()
	call.TimeoutMS = 100
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		return c.Run("a", func(ctx context.Context, _ StepInfo) (any, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
	}
	outcome := Execute(t.Context(), call, workflow, Env{Transport: transport}, time.Now())
	assert.Equal(t, OutcomeStopped, outcome.Outcome)
}

func TestCutError_DropsDataThenCutsTheMessage(t *testing.T) {
	t.Parallel()
	small := &ErrorBody{Type: "x", Message: "short", Data: jsontext.Value(`{"a":1}`)}
	assert.Equal(t, small, cutError(&ErrorBody{Type: "x", Message: "short", Data: jsontext.Value(`{"a":1}`)}))

	withData := cutError(&ErrorBody{Type: "x", Message: "short", Data: jsontext.Value(`"` + strings.Repeat("d", maxErrorBytes) + `"`)})
	assert.Nil(t, withData.Data)
	assert.Equal(t, "short", withData.Message)
	assert.True(t, withData.Cut)

	long := cutError(&ErrorBody{Type: "type", Message: strings.Repeat("é", maxErrorBytes)})
	assert.True(t, long.Cut)
	assert.LessOrEqual(t, len(long.Type)+len(long.Message), maxErrorBytes)
	assert.True(t, strings.HasPrefix(strings.Repeat("é", maxErrorBytes), long.Message), "cut at a character")
}

func TestCheckJSON_RefusesWhatTheProtocolRefuses(t *testing.T) {
	t.Parallel()
	ok, err := encode(nested(maxJSONDepth))
	require.NoError(t, err)
	require.NoError(t, checkJSON(ok))
	deep, err := encode(nested(maxJSONDepth + 1))
	require.NoError(t, err)
	require.Error(t, checkJSON(deep))
	require.Error(t, checkJSON([]byte("\"\xff\"")))
	require.Error(t, checkJSON([]byte("NaN")))
	require.Error(t, checkJSON([]byte("1 2")))
	require.Error(t, checkJSON(nil))
}

func TestExecute_ConcurrencyLimitsBranchesAndAWaitingBranchKeepsItsPlace(t *testing.T) {
	t.Parallel()
	t.Run("at most n branches run, in item order", func(t *testing.T) {
		t.Parallel()
		var running, most atomic.Int32
		work := func(i int) func(*Context) (any, error) {
			return func(c *Context) (any, error) {
				return c.Run("work", func(context.Context, StepInfo) (any, error) {
					now := running.Add(1)
					for {
						seen := most.Load()
						if now <= seen || most.CompareAndSwap(seen, now) {
							break
						}
					}
					time.Sleep(20 * time.Millisecond)
					running.Add(-1)
					return i, nil
				})
			}
		}
		fns := make([]func(*Context) (any, error), 6)
		for i := range fns {
			fns[i] = work(i)
		}
		var settled []Settled
		workflow := func(c *Context, _ jsontext.Value) (any, error) {
			var err error
			settled, err = c.All("limited", Items(fns...), Concurrency(2))
			return nil, err
		}
		outcome := Execute(t.Context(), testCall(), workflow, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
		require.Equal(t, OutcomeCompleted, outcome.Outcome)
		assert.LessOrEqual(t, most.Load(), int32(2))
		require.Len(t, settled, 6)
		for i, s := range settled {
			assert.Equal(t, strconv.Itoa(i), s.Label)
			assert.Equal(t, strconv.Itoa(i), string(s.Value))
		}
	})

	t.Run("a branch that waits keeps its place", func(t *testing.T) {
		t.Parallel()
		var ran atomic.Bool
		workflow := func(c *Context, _ jsontext.Value) (any, error) {
			_, err := c.All("limited", Items(
				func(c *Context) (any, error) { return nil, c.Sleep("nap", time.Hour) },
				func(c *Context) (any, error) {
					return c.Run("work", func(context.Context, StepInfo) (any, error) {
						ran.Store(true)
						return 1, nil
					})
				},
			), Concurrency(1))
			return nil, err
		}
		outcome := Execute(t.Context(), testCall(), workflow, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
		require.Equal(t, OutcomeWaiting, outcome.Outcome)
		assert.Equal(t, []string{Key("limited:0:0", "nap", 0)}, outcome.Blocked)
		assert.False(t, ran.Load(), "the second branch had no place")
	})
}

func TestExecute_WithRetrySendsThePolicyWithAFailedTry(t *testing.T) {
	t.Parallel()
	transport := &memTransport{answer: savedAll}
	policy := jsontext.Value(`{"max_attempts":3,"backoff":"fixed","initial_delay_secs":1}`)
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		_, err := c.Run("a", func(context.Context, StepInfo) (any, error) {
			return nil, &Error{Message: "busy"}
		}, WithRetry(policy))
		if err == nil {
			return nil, nil //nolint:nilnil // the test fails on the outcome when the step does not fail
		}
		_, err = c.Run("b", func(context.Context, StepInfo) (any, error) {
			return nil, &Error{Type: "declined", Message: "no", Retry: new(false)}
		}, WithRetry(policy))
		return nil, err
	}
	outcome := Execute(t.Context(), testCall(), workflow, Env{Transport: transport}, time.Now())
	require.Equal(t, OutcomeFailed, outcome.Outcome)
	saves := transport.saved()
	require.Len(t, saves, 2)
	var a, b SaveRequest
	require.NoError(t, decode(saves[0], &a))
	require.NoError(t, decode(saves[1], &b))
	assert.JSONEq(t, string(policy), string(a.Steps[0].Retry))
	assert.Nil(t, b.Steps[0].Retry, "an error with retry false sends no policy")
	assert.Equal(t, Key("", "b", 0), outcome.Step)
}
