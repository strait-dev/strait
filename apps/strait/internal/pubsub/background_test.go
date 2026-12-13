package pubsub

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/redisadapter"
)

// deadlineHook runs inside the adapter's hook and keeps the time each call was given.
type deadlineHook struct{ left []time.Duration }

func (h *deadlineHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *deadlineHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.record(ctx)
		return next(ctx, cmd)
	}
}

func (h *deadlineHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.record(ctx)
		return next(ctx, cmds)
	}
}

func (h *deadlineHook) record(ctx context.Context) {
	if deadline, ok := ctx.Deadline(); ok {
		h.left = append(h.left, time.Until(deadline))
	}
}

// A live update that the relay sends is gone when its publish is cut off, and no request waits for
// it, so it must not get the short deadline that protects a request.
func TestEVT353_ABackgroundPublishGetsTheGuardedDeadline(t *testing.T) {
	t.Parallel()
	const call, guarded = time.Minute, time.Hour
	update := PubSubMessage{Channel: "project:p:runs", Data: []byte("1")}
	one, many := []PubSubMessage{update}, []PubSubMessage{update, update}

	for name, tc := range map[string]struct {
		mark     func(context.Context) context.Context
		messages []PubSubMessage
		above    time.Duration
		upTo     time.Duration
	}{
		"EVT-353 a batch in the background": {mark: InBackground, messages: many, above: call, upTo: guarded},
		"EVT-353 one in the background":     {mark: InBackground, messages: one, above: call, upTo: guarded},
		"EVT-353 a batch a request sends": {
			mark: func(ctx context.Context) context.Context { return ctx }, messages: many, upTo: call,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newMuxFixture(t)
			hook := &deadlineHook{}
			f.publisher.client.AddHook(redisadapter.New(redisadapter.Config{CallTimeout: call, GuardedCallTimeout: guarded}))
			f.publisher.client.AddHook(hook)

			require.NoError(t, f.publisher.PublishBatch(tc.mark(t.Context()), tc.messages))

			require.NotEmpty(t, hook.left)
			got := hook.left[len(hook.left)-1]
			assert.Greater(t, got, tc.above)
			assert.LessOrEqual(t, got, tc.upTo)
		})
	}
}
