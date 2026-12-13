package workers

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/sourcegraph/conc"

	"strait/internal/crashpoint"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// sendQueueSize is how many messages wait for a worker that is slow to read before dispatchers wait
// with them. A gateway's queue also has room for a task in every slot, because its delivery never
// waits.
const sendQueueSize = 32

// sendLoopOption tunes startWorkerSendLoop.
type sendLoopOption func(*sendLoopConfig)

type sendLoopConfig struct {
	stallTimeout time.Duration
	abort        <-chan struct{}
	abortErr     func() error
	handoff      *streamHandoff
}

// withSendHandoff records each assignment before it is sent, and drops the ones
// a replaced stream may no longer send.
func withSendHandoff(handoff *streamHandoff) sendLoopOption {
	return func(c *sendLoopConfig) { c.handoff = handoff }
}

// withSendAbort closes the send loop with abortErr() when abort is closed.
func withSendAbort(abort <-chan struct{}, abortErr func() error) sendLoopOption {
	return func(c *sendLoopConfig) {
		c.abort = abort
		c.abortErr = abortErr
	}
}

// withSendStallTimeout overrides how long a worker may stop reading while its
// send buffer is full before the stream is closed.
func withSendStallTimeout(d time.Duration) sendLoopOption {
	return func(c *sendLoopConfig) { c.stallTimeout = d }
}

// startWorkerSendLoop forwards queued server messages to the worker. A worker
// that stops reading blocks stream.Send; once that has lasted the stall
// timeout with the send buffer full, the stream is closed so a stuck worker
// cannot hold dispatchers and credits forever.
//
//nolint:gocognit // The claim of an assignment and its send stay in one loop.
func startWorkerSendLoop(
	ctx context.Context,
	wg *conc.WaitGroup,
	streamErr chan<- error,
	sendCh <-chan *workerv1.ServerMessage,
	stream workerv1.WorkerService_StreamTasksServer,
	opts ...sendLoopOption,
) {
	cfg := sendLoopConfig{stallTimeout: workerSendStallTimeout}
	for _, opt := range opts {
		opt(&cfg)
	}
	var watch *sendStallWatch
	if cfg.stallTimeout > 0 {
		watch = newSendStallWatch(cfg.stallTimeout, sendCh, streamErr)
	}
	goStreamLoop(wg, "send", reportStreamEnd(streamErr), func() {
		defer watch.disarm()
		for {
			select {
			case <-ctx.Done():
				streamErr <- nil
				return
			case <-cfg.abort:
				streamErr <- cfg.abortErr()
				return
			case msg, open := <-sendCh:
				if !open {
					streamErr <- nil
					return
				}
				if !cfg.handoff.claim(msg) {
					continue
				}
				watch.arm()
				err := stream.Send(msg)
				watch.disarm()
				if err != nil {
					streamErr <- fmt.Errorf("send: %w", err)
					return
				}
				if msg.GetTaskAssignment() != nil {
					crashpoint.Hit(crashpoint.WorkersAfterSend)
				}
			}
		}
	})
}

// sendStallWatch reports errWorkerSendStalled when one Send stays blocked for
// the stall timeout while the send buffer is full. Ending the stream then
// cancels its context, which unblocks the Send.
type sendStallWatch struct {
	mu      sync.Mutex
	timer   *time.Timer
	armed   bool
	stall   time.Duration
	recheck time.Duration
}

func newSendStallWatch(stall time.Duration, sendCh <-chan *workerv1.ServerMessage, streamErr chan<- error) *sendStallWatch {
	w := &sendStallWatch{stall: stall, recheck: max(stall/10, time.Millisecond)}
	// The callback only runs after arm, which happens after w.timer is set.
	w.timer = time.AfterFunc(time.Hour, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if !w.armed {
			return
		}
		if len(sendCh) < min(cap(sendCh), sendQueueSize) {
			w.timer.Reset(w.recheck)
			return
		}
		select {
		case streamErr <- errWorkerSendStalled:
		default:
		}
	})
	w.timer.Stop()
	return w
}

func (w *sendStallWatch) arm() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.armed = true
	w.timer.Reset(w.stall)
}

func (w *sendStallWatch) disarm() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.armed = false
	w.timer.Stop()
}
