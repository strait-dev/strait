package redisadapter

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

var errAway = errors.New("redis is away")

// breakerStep is one command. What Redis does with it is scripted.
type breakerStep struct {
	wait  time.Duration // since the step before
	reply error
	gone  bool // the caller has given up
	sent  bool
	state string
}

// TestREST162_WhenTheBreakerMoves holds the exact moments at which the breaker opens, probes and
// closes, and which answers count, for a threshold of 3 and a cooldown of one second.
func TestREST162_WhenTheBreakerMoves(t *testing.T) {
	t.Parallel()
	const cooldown = time.Second
	failed := breakerStep{reply: errAway, sent: true, state: StateClosed}
	answered := breakerStep{sent: true, state: StateClosed}
	opens := breakerStep{reply: errAway, sent: true, state: StateOpen}
	refused := breakerStep{state: StateOpen}
	open := []breakerStep{failed, failed, opens}

	for _, test := range []struct {
		name  string
		steps []breakerStep
	}{
		{"the third failure in a row opens it, and the next call is refused", append(open[:3:3], refused)},
		{"an answer sets the count back to zero", []breakerStep{failed, failed, answered, failed, failed, opens}},
		{"an error reply is an answer", []breakerStep{
			failed, failed, {reply: redis.Nil, sent: true, state: StateClosed}, failed, failed, opens,
		}},
		{"a caller that gave up neither counts nor sets the count back", []breakerStep{
			failed, failed, {reply: context.Canceled, gone: true, sent: true, state: StateClosed}, opens,
		}},
		{"a deadline of our own counts", []breakerStep{
			failed, failed, {reply: context.DeadlineExceeded, sent: true, state: StateOpen},
		}},
		{"it refuses until the cooldown has passed, then one answer closes it", append(open[:3:3],
			breakerStep{wait: cooldown - 1, state: StateOpen}, breakerStep{wait: 1, sent: true, state: StateClosed},
		)},
		{"a probe that fails opens it for another whole cooldown", append(open[:3:3],
			breakerStep{wait: cooldown, reply: errAway, sent: true, state: StateOpen},
			breakerStep{wait: cooldown - 1, state: StateOpen}, breakerStep{wait: 1, sent: true, state: StateClosed},
		)},
		{"after it closed it takes three failures again", append(open[:3:3],
			breakerStep{wait: cooldown, sent: true, state: StateClosed}, failed, failed, opens,
		)},
		{"a probe counts although its caller has gone", append(open[:3:3],
			breakerStep{wait: cooldown, reply: errAway, gone: true, sent: true, state: StateOpen},
			breakerStep{wait: cooldown, gone: true, sent: true, state: StateClosed},
		)},
		{"it does not close by itself", append(open[:3:3],
			breakerStep{wait: time.Hour, sent: true, state: StateClosed},
		)},
	} {
		t.Run("REST-162 "+test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				a := New(Config{Failures: 3, Cooldown: cooldown})
				for i, step := range test.steps {
					time.Sleep(step.wait)
					ctx, cancel := context.WithCancel(With(t.Context(), RateLimit))
					if step.gone {
						cancel()
					}
					sent := false
					err := a.ProcessHook(func(context.Context, redis.Cmder) error {
						sent = true
						return step.reply
					})(ctx, redis.NewStatusCmd(ctx, "ping"))
					cancel()

					assert.Equal(t, step.sent, sent, "step %d", i)
					assert.Equal(t, step.state, a.State(RateLimit), "step %d", i)
					if step.sent {
						require.Equal(t, step.reply, err, "step %d returns what Redis answered", i)
					} else {
						require.ErrorIs(t, err, ErrUnavailable, "step %d", i)
					}
				}
			})
		})
	}
}

// TestREST162_ASlowProbeStaysTheOnlyOne covers a patient call, whose deadline is longer than the
// cooldown. A breaker that stopped waiting for such a probe would drop its answer and could stay half
// open for as long as calls keep coming.
func TestREST162_ASlowProbeStaysTheOnlyOne(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a := New(Config{Failures: 1, Cooldown: time.Second})
		call := func(took time.Duration, reply error) error {
			ctx := With(t.Context(), AuthLockout)
			return a.ProcessHook(func(context.Context, redis.Cmder) error {
				time.Sleep(took)
				return reply
			})(ctx, redis.NewStatusCmd(ctx, "ping"))
		}
		require.ErrorIs(t, call(0, errAway), errAway)
		time.Sleep(time.Second)

		probe := tasks.New(t)
		probe.Go(func() { assert.NoError(t, call(2500*time.Millisecond, nil)) })
		for range 4 {
			time.Sleep(600 * time.Millisecond)
			require.ErrorIs(t, call(0, nil), ErrUnavailable)
			require.Equal(t, StateHalfOpen, a.State(AuthLockout))
		}
		probe.Wait()
		assert.Equal(t, StateClosed, a.State(AuthLockout))
	})
}
