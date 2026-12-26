package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// WFL-138: a step.all is bounded by two limits. The client refuses a group of more branches than the call allows
// (200 unless the project set another limit; the server sends it in every call) with strait.invalid_step before it runs a branch
// or saves a row; a group within it runs its branches at the concurrency asked, with each branch saved as its own
// row. The server counts them too (TestRunLimits_WFL138_TheServerCountsTheBranchesOfEveryConstruct).
func TestAll_WFL138_AGroupIsRefusedOver200BranchesAndRunsAtItsConcurrencyWithin(t *testing.T) {
	t.Parallel()
	items := func(n int, fn func(c *Context) (any, error)) []Branch {
		fns := make([]func(c *Context) (any, error), n)
		for i := range fns {
			fns[i] = fn
		}
		return Items(fns...)
	}

	t.Run("WFL-138 10,000 items with concurrency 10 are refused before any branch runs", func(t *testing.T) {
		t.Parallel()
		d := newP530Drive(t, straitScript{})
		var ran atomic.Int64
		out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
			return c.All("pages", items(10_000, func(*Context) (any, error) {
				ran.Add(1)
				return 1, nil
			}), Concurrency(10))
		})
		require.Equal(t, OutcomeFailed, out.Outcome)
		require.NotNil(t, out.Error)
		assert.Equal(t, TypeInvalidStep, out.Error.Type)
		assert.Contains(t, out.Error.Message, "1 to 200 branches")
		assert.Zero(t, ran.Load(), "no branch ran")
		_, saves, _, _ := d.fake.snapshot()
		assert.Empty(t, saves, "nothing was saved")
	})

	t.Run("WFL-138 201 branches are refused and 200 run", func(t *testing.T) {
		t.Parallel()
		over := newP530Drive(t, straitScript{})
		out := over.call(func(c *Context, _ jsontext.Value) (any, error) {
			return c.All("pages", items(201, func(*Context) (any, error) { return 1, nil }))
		})
		require.Equal(t, OutcomeFailed, out.Outcome)
		assert.Equal(t, TypeInvalidStep, out.Error.Type)

		d := newP530Drive(t, straitScript{})
		var mu sync.Mutex
		var running, most int
		out = d.call(func(c *Context, _ jsontext.Value) (any, error) {
			branches := make([]Branch, 200)
			for i := range branches {
				branches[i] = Branch{Label: strconv.Itoa(i), Run: func(c *Context) (any, error) {
					return c.Run("work", func(context.Context, StepInfo) (any, error) {
						mu.Lock()
						running++
						most = max(most, running)
						mu.Unlock()
						defer func() {
							mu.Lock()
							running--
							mu.Unlock()
						}()
						return 1, nil
					})
				}}
			}
			return c.All("pages", branches, Concurrency(10))
		})
		require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out.Error)
		assert.LessOrEqual(t, most, 10, "at most 10 branches ran at once")
		assert.Len(t, d.fake.journalRows(), 200, "each of the 200 branches saved its own row")
	})

	t.Run("WFL-138 the limit is the one the call carries", func(t *testing.T) {
		t.Parallel()
		d := newP530Drive(t, straitScript{})
		d.extra = map[string]jsontext.Value{"limits": jsontext.Value(`{"inline_bytes":262144,"steps":1000,"branches":3}`)}
		out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
			return c.All("pages", items(4, func(*Context) (any, error) { return 1, nil }))
		})
		require.Equal(t, OutcomeFailed, out.Outcome)
		assert.Equal(t, TypeInvalidStep, out.Error.Type)
		assert.Contains(t, out.Error.Message, "1 to 3 branches")
	})
}
