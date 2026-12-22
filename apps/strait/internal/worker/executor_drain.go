package worker

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/queue"
)

const (
	executorPollTriggerDrain    = "drain"
	executorPollTriggerExternal = "external_wake"
	executorPollTriggerDegraded = "degraded"
	executorPollTriggerTicker   = "ticker"
)

const (
	// drainGap is how long after a claim the slots that open are gathered for the next one. A claim costs
	// the database about four commits whether it takes one run or fifty, so a claim for each finished run
	// would spend most of what the database can commit on claims.
	drainGap = 10 * time.Millisecond
	// drainGather is the same for the first slot that opens after a quiet spell. The runs of one claim
	// tend to finish together too.
	drainGather = 5 * time.Millisecond
	// A drain does not wait for more open slots than drainRoomMax, or than one in drainRoomShare of all.
	drainRoomMax   = 25
	drainRoomShare = 4
)

// claimMore says what a claim left behind, as far as the claim can tell.
type claimMore struct {
	// backlog says runs are left that a slot can take once one opens: a pass claimed all it asked for.
	backlog bool
	// refill says the open slots of this process can take them now.
	refill bool
	// workers is how many more runs of workers their open slots can take now, when those have slots of their own.
	workers int
}

func (m claimMore) or(other claimMore) claimMore {
	return claimMore{backlog: m.backlog || other.backlog, refill: m.refill || other.refill, workers: max(m.workers, other.workers)}
}

// drainController asks for claims while a backlog lasts, without another wake.
type drainController struct {
	wake chan struct{}
	// backlogHint and refillHint are the claimMore of the last claim.
	backlogHint atomic.Bool
	refillHint  atomic.Bool
	// workersHint is that of claimMore too.
	workersHint atomic.Int64
	// finished counts the runs that gave their slot back since the last claim began.
	finished atomic.Int64
	metrics  *queue.QueueMetrics
}

func newDrainController(metrics *queue.QueueMetrics) *drainController {
	return &drainController{
		wake:    make(chan struct{}, 1),
		metrics: metrics,
	}
}

func (d *drainController) wakeChan() <-chan struct{} {
	if d == nil {
		return nil
	}
	return d.wake
}

func (d *drainController) observe(more claimMore) {
	if d == nil {
		return
	}
	d.backlogHint.Store(more.backlog)
	d.refillHint.Store(more.refill)
	d.workersHint.Store(int64(more.workers))
}

func (d *drainController) clear() { d.observe(claimMore{}) }

// claiming marks the start of a claim, which sees every slot that is open by now.
func (d *drainController) claiming() {
	if d != nil {
		d.finished.Store(0)
	}
}

// slotFreed asks for a claim for the slot of a finished run.
func (d *drainController) slotFreed(ctx context.Context) {
	if d == nil {
		return
	}
	d.finished.Add(1)
	d.request(ctx)
}

// room is how many of the open slots the backlog can use: all of them, or only those of the runs that
// finished since the last claim when that one took what the workers had room for. To
// those come the slots of workers it left open for the size of one claim.
func (d *drainController) room(open int) int {
	if d == nil {
		return open
	}
	workers := int(d.workersHint.Load())
	if d.refillHint.Load() {
		return open + workers
	}
	return min(open, int(d.finished.Load())) + workers
}

// drainRoom is how many open slots are worth a claim within drainGap of the last one.
func drainRoom(limit, batch int) int {
	room := min(limit/drainRoomShare, drainRoomMax)
	if batch > 0 {
		room = min(room, batch)
	}
	return max(room, 1)
}

func (d *drainController) request(ctx context.Context) {
	if d == nil || !d.backlogHint.Load() {
		return
	}
	if d.metrics != nil {
		d.metrics.ExecutorDrainWakeRequested.Add(ctx, 1)
	}
	select {
	case d.wake <- struct{}{}:
		if d.metrics != nil {
			d.metrics.ExecutorDrainWakeDelivered.Add(ctx, 1)
		}
	default:
		if d.metrics != nil {
			d.metrics.ExecutorDrainWakeCoalesced.Add(ctx, 1)
		}
	}
}

func (d *drainController) hasBacklogHint() bool {
	return d != nil && d.backlogHint.Load()
}

func recordExecutorPoll(ctx context.Context, metrics *queue.QueueMetrics, trigger string) {
	if metrics == nil {
		return
	}
	metrics.ExecutorPolls.Add(ctx, 1, metric.WithAttributes(attribute.String("trigger", trigger)))
}
