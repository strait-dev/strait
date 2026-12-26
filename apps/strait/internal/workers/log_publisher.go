package workers

import (
	"context"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"strait/internal/pubsub"
)

const (
	// logPublishQueue is how many log lines of this node may wait for Redis.
	// A line that does not fit is dropped: log delivery is best effort and must
	// not slow results or heartbeats.
	logPublishQueue = 8192
	// logPublishBatch is the most lines one pipeline carries.
	logPublishBatch = 256
	// logPublishTimeout bounds one pipeline, and how long a result waits for
	// the lines queued before it.
	logPublishTimeout = 2 * time.Second
	// logPublishShutdownBudget bounds the publishing of what is still queued
	// when the node stops. Past it the lines left are dropped: with a Redis that
	// does not answer, one timeout per queued batch would hold the shutdown for
	// minutes.
	logPublishShutdownBudget = 5 * time.Second
)

// logPublisher publishes the log lines of every worker stream on this node.
// Lines that arrive while a publish is in flight go out together in the next
// one, so an idle node adds no delay. One queue and one sender keep the order
// each stream sent.
type logPublisher struct {
	pub   pubsub.Publisher
	queue chan logPublishItem
	// mu guards pending, the queued lines of each channel that are not yet published.
	mu      sync.Mutex
	pending map[string]int
	// stopped is closed when run returns.
	stopped chan struct{}
	// publishTimeout and shutdownBudget override logPublishTimeout and
	// logPublishShutdownBudget when set.
	publishTimeout time.Duration
	shutdownBudget time.Duration
}

// logPublishItem is a log line, or a marker when reached is set.
type logPublishItem struct {
	msg pubsub.PubSubMessage
	// reached is closed once every line queued before the marker is published.
	reached chan struct{}
}

func newLogPublisher(pub pubsub.Publisher, capacity int) *logPublisher {
	return &logPublisher{
		pub:     pub,
		queue:   make(chan logPublishItem, capacity),
		stopped: make(chan struct{}),
		pending: make(map[string]int),
	}
}

// count adds delta to the pending lines of a channel.
func (p *logPublisher) count(channel string, delta int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending[channel] += delta; p.pending[channel] <= 0 {
		delete(p.pending, channel)
	}
}

func (p *logPublisher) hasPending(channel string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pending[channel] > 0
}

// enqueue adds a line without waiting. It reports false when the queue is full
// and the line was dropped.
func (p *logPublisher) enqueue(ctx context.Context, msg pubsub.PubSubMessage) bool {
	select {
	case <-p.stopped:
		// Nothing reads the queue any more, so a line queued now would only sit.
		recordWorkerLogLines(ctx, logLineDropped, 1)
		return false
	default:
	}
	p.count(msg.Channel, 1)
	select {
	case p.queue <- logPublishItem{msg: msg}:
		return true
	default:
		p.count(msg.Channel, -1)
		recordWorkerLogLines(ctx, logLineDropped, 1)
		return false
	}
}

// drain returns once the lines of the channel queued before the call are published,
// so a run's last lines reach subscribers before its result does. It returns at
// once when none is queued, whatever other runs wait for. It gives up after
// logPublishTimeout, when ctx ends, or when the publisher stops. A nil
// logPublisher publishes as it goes and has nothing to wait for.
func (p *logPublisher) drain(ctx context.Context, channel string) {
	if p == nil || !p.hasPending(channel) {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()
	reached := make(chan struct{})
	select {
	case p.queue <- logPublishItem{reached: reached}:
	case <-p.stopped:
		return
	case <-ctx.Done():
		return
	}
	select {
	case <-reached:
	case <-p.stopped:
	case <-ctx.Done():
	}
}

// run publishes queued lines until ctx ends, then publishes what is left for at
// most the shutdown budget and drops the rest.
func (p *logPublisher) run(ctx context.Context) {
	defer close(p.stopped)
	publishCtx := context.WithoutCancel(ctx)
	for {
		// A full queue keeps the first case ready, and select would then pick
		// it as often as the shutdown: look at the shutdown first.
		if ctx.Err() != nil {
			p.flushOnShutdown(publishCtx)
			return
		}
		select {
		case item := <-p.queue:
			p.publishFrom(publishCtx, item)
		case <-ctx.Done():
		}
	}
}

func (p *logPublisher) flushOnShutdown(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, p.budget())
	defer cancel()
	for {
		select {
		case item := <-p.queue:
			if ctx.Err() != nil {
				p.discard(ctx, item)
				continue
			}
			p.publishFrom(ctx, item)
		default:
			return
		}
	}
}

// discard drops a queued line the shutdown budget left no time for. A marker is
// released, so the result waiting behind it goes on.
func (p *logPublisher) discard(ctx context.Context, item logPublishItem) {
	if item.reached != nil {
		close(item.reached)
		return
	}
	p.count(item.msg.Channel, -1)
	recordWorkerLogLines(context.WithoutCancel(ctx), logLineDropped, 1)
}

func (p *logPublisher) timeout() time.Duration {
	if p.publishTimeout > 0 {
		return p.publishTimeout
	}
	return logPublishTimeout
}

func (p *logPublisher) budget() time.Duration {
	if p.shutdownBudget > 0 {
		return p.shutdownBudget
	}
	return logPublishShutdownBudget
}

// publishFrom publishes item together with whatever else is already queued.
func (p *logPublisher) publishFrom(ctx context.Context, item logPublishItem) {
	var (
		batch   []pubsub.PubSubMessage
		markers []chan struct{}
	)
collect:
	for {
		if item.reached != nil {
			markers = append(markers, item.reached)
		} else {
			batch = append(batch, item.msg)
		}
		if len(batch) == logPublishBatch {
			break
		}
		select {
		case item = <-p.queue:
		default:
			break collect
		}
	}
	p.publish(ctx, batch)
	for _, reached := range markers {
		close(reached)
	}
}

// publish sends one batch. A failure, or a panic in the publisher, costs the
// batch and not the loop behind it: the lines are counted as failed.
func (p *logPublisher) publish(ctx context.Context, batch []pubsub.PubSubMessage) {
	if len(batch) == 0 {
		return
	}
	defer func() {
		for i := range batch {
			p.count(batch[i].Channel, -1)
		}
	}()
	defer func() {
		if r := recover(); r != nil {
			recordWorkerLogLines(ctx, logLineFailed, len(batch))
			slog.Error("grpc log line publish panicked", "lines", len(batch), "panic", r, "stack", string(debug.Stack()))
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()
	if err := p.pub.PublishBatch(ctx, batch); err != nil {
		recordWorkerLogLines(ctx, logLineFailed, len(batch))
		slog.Warn("grpc log line publish failed", "lines", len(batch), fieldError, err)
		return
	}
	recordWorkerLogLines(ctx, logLinePublished, len(batch))
}
