package grpc

import (
	"context"
	"log/slog"
	"sync/atomic"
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
)

// logPublisher publishes the log lines of every worker stream on this node.
// Lines that arrive while a publish is in flight go out together in the next
// one, so an idle node adds no delay. One queue and one sender keep the order
// each stream sent.
type logPublisher struct {
	pub   pubsub.Publisher
	queue chan logPublishItem
	// pending counts queued lines that are not yet published.
	pending atomic.Int64
	// stopped is closed when run returns.
	stopped chan struct{}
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
	}
}

// enqueue adds a line without waiting. It reports false when the queue is full
// and the line was dropped.
func (p *logPublisher) enqueue(ctx context.Context, msg pubsub.PubSubMessage) bool {
	p.pending.Add(1)
	select {
	case p.queue <- logPublishItem{msg: msg}:
		return true
	default:
		p.pending.Add(-1)
		recordWorkerLogLines(ctx, logLineDropped, 1)
		return false
	}
}

// drain returns once the lines queued before the call are published, so a run's
// last lines reach subscribers before its result does. It gives up after
// logPublishTimeout, when ctx ends, or when the publisher stops. A nil
// logPublisher publishes as it goes and has nothing to wait for.
func (p *logPublisher) drain(ctx context.Context) {
	if p == nil || p.pending.Load() == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, logPublishTimeout)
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

// run publishes queued lines until ctx ends, then publishes what is left.
func (p *logPublisher) run(ctx context.Context) {
	defer close(p.stopped)
	publishCtx := context.WithoutCancel(ctx)
	for {
		select {
		case item := <-p.queue:
			p.publishFrom(publishCtx, item)
		case <-ctx.Done():
			for {
				select {
				case item := <-p.queue:
					p.publishFrom(publishCtx, item)
				default:
					return
				}
			}
		}
	}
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

func (p *logPublisher) publish(ctx context.Context, batch []pubsub.PubSubMessage) {
	if len(batch) == 0 {
		return
	}
	defer p.pending.Add(-int64(len(batch)))
	ctx, cancel := context.WithTimeout(ctx, logPublishTimeout)
	defer cancel()
	if err := p.pub.PublishBatch(ctx, batch); err != nil {
		recordWorkerLogLines(ctx, logLineFailed, len(batch))
		slog.Warn("grpc log line publish failed", "lines", len(batch), "error", err)
		return
	}
	recordWorkerLogLines(ctx, logLinePublished, len(batch))
}
