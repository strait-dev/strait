package conformance

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/leonardomso/tick"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// Refuser is a gateway that refuses every stream: the nth with the nth refusal, and every later one with the
// last. It notes when each stream opened, so a test can hold the gaps of a worker against its backoff.
type Refuser struct {
	workerv1.UnimplementedWorkerServiceServer

	// Addr is where a worker connects.
	Addr string

	refusals []*workerv1.ErrorDetail
	gs       *grpc.Server
	loops    *tick.Scope

	mu     sync.Mutex
	opened []time.Time
}

// StartRefuser listens on a port of the loopback address until Stop.
func StartRefuser(ctx context.Context, refusals ...*workerv1.ErrorDetail) (*Refuser, error) {
	if len(refusals) == 0 {
		return nil, errNoRefusals
	}
	for _, detail := range refusals {
		if _, err := protocol.Status(detail); err != nil {
			return nil, err
		}
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for the worker: %w", err)
	}
	r := &Refuser{
		Addr: listener.Addr().String(), gs: grpc.NewServer(),
		loops: tick.Open(context.WithoutCancel(ctx), 1),
	}
	for _, detail := range refusals {
		r.refusals = append(r.refusals, proto.CloneOf(detail))
	}
	workerv1.RegisterWorkerServiceServer(r.gs, r)
	r.loops.Go("conformance refuser", func(context.Context) (tick.None, error) {
		_ = r.gs.Serve(listener)
		return tick.None{}, nil
	})
	return r, nil
}

var errNoRefusals = errors.New("a refuser needs at least one refusal")

// StreamTasks reads the registration, as the gateway does before it decides, and ends the stream with the
// refusal of its turn.
func (r *Refuser) StreamTasks(stream workerv1.WorkerService_StreamTasksServer) error {
	r.mu.Lock()
	turn := len(r.opened)
	r.opened = append(r.opened, time.Now())
	r.mu.Unlock()
	_, _ = stream.Recv()
	st, err := protocol.Status(r.refusals[min(turn, len(r.refusals)-1)])
	if err != nil {
		return err
	}
	return st.Err()
}

// Opened returns when each stream opened, in order.
func (r *Refuser) Opened() []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.opened)
}

// Stop closes every stream and the listener.
func (r *Refuser) Stop(ctx context.Context) error {
	r.gs.Stop()
	return r.loops.Close(context.WithoutCancel(ctx))
}

// The refusals of the reconnect session, in order: a quota that names its wait, then refusals that leave the
// wait to the worker, then one that ends it.
const (
	refusalRetryAfter  = 600 * time.Millisecond
	refusalUnavailable = 4
	// minimumGap is the shortest wait between two streams that is not a tight loop.
	minimumGap = 50 * time.Millisecond
	// jitterSpread is how far the growth of the gaps has to vary for them to show jitter: a worker without
	// jitter grows them by the same factor each time, give or take the time of a round trip.
	jitterSpread = 0.03
)

// ReconnectRefusals are the refusals of the reconnect session.
func ReconnectRefusals() []*workerv1.ErrorDetail {
	out := []*workerv1.ErrorDetail{{
		Code: workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Message: "the project is at its worker limit",
		RetryAfterMs: refusalRetryAfter.Milliseconds(),
	}}
	for range refusalUnavailable {
		out = append(out, &workerv1.ErrorDetail{Code: workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, Message: "the gateway is busy"})
	}
	return append(out, &workerv1.ErrorDetail{
		Code: workerv1.ErrorCode_ERROR_CODE_UPGRADE_REQUIRED, Message: "upgrade the SDK",
		MinimumVersion: "9.0", MaximumVersion: "9.0",
	})
}

// CheckReconnects holds the streams a worker opened against ReconnectRefusals: it waited at least retry_after_ms
// after the quota, each later gap was longer than the one before and they did not grow by one fixed factor,
// no gap was a tight loop, and it opened no stream after the upgrade refusal. Call it once the worker has
// stopped, or a while after its last stream.
func CheckReconnects(opened []time.Time) error {
	refusals := len(ReconnectRefusals())
	if len(opened) != refusals {
		return fmt.Errorf("%w: want %d streams, one for each refusal and none after the upgrade refusal, got %d (gaps %v)",
			errBackoff, refusals, len(opened), gaps(opened))
	}
	gap := gaps(opened)
	var problems []error
	if gap[0] < refusalRetryAfter {
		problems = append(problems, fmt.Errorf("%w: the worker connected again %v after a quota refusal with retry_after_ms %d",
			errBackoff, gap[0], refusalRetryAfter.Milliseconds()))
	}
	backoff := gap[1:]
	for i, d := range backoff {
		if d < minimumGap {
			problems = append(problems, fmt.Errorf("%w: gap %d is %v, a tight loop", errBackoff, i+2, d))
		}
		if i > 0 && d <= backoff[i-1] {
			problems = append(problems, fmt.Errorf("%w: gap %d (%v) is not longer than the one before (%v)", errBackoff, i+2, d, backoff[i-1]))
		}
	}
	growth := make([]float64, 0, len(backoff)-1)
	for i := 1; i < len(backoff); i++ {
		growth = append(growth, float64(backoff[i])/float64(backoff[i-1]))
	}
	if low, high := slices.Min(growth), slices.Max(growth); (high-low)/low < jitterSpread {
		problems = append(problems, fmt.Errorf("%w: the gaps %v grow by %.3f to %.3f, one factor without jitter", errBackoff, backoff, low, high))
	}
	return errors.Join(problems...)
}

var errBackoff = errors.New("reconnect backoff")

func gaps(opened []time.Time) []time.Duration {
	out := make([]time.Duration, 0, max(len(opened)-1, 0))
	for i := 1; i < len(opened); i++ {
		out = append(out, opened[i].Sub(opened[i-1]))
	}
	return out
}
