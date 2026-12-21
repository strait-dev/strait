package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/leonardomso/tick"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// The words of a result's status, and the one of a call that has no result yet.
const (
	statusSuccess = "success"
	statusFailed  = "failed"
	statusRunning = "running"
)

// Client is the reference worker: the smallest client that keeps every rule of the
// worker protocol that the sessions need. It sends nothing before its registration, beats from
// connected on, acknowledges a call before it runs it, answers with the identity and
// claim of the assignment, reports the calls that run when it connects again, and stops the handler of a
// call the server cancels.
type Client struct {
	session Session
	// backoff, when set, opens another stream after the server refused or ended one with an error.
	backoff *Backoff
	// edit changes a message before it is sent, or drops it by returning nil. It is how
	// the self test breaks the client.
	edit func(*workerv1.WorkerMessage) *workerv1.WorkerMessage
}

// NewClient returns a reference worker for one session.
func NewClient(session Session) *Client { return &Client{session: session} }

// ReferenceWorker is Client as a Worker.
func ReferenceWorker(ctx context.Context, session Session) error { return NewClient(session).Run(ctx) }

// Backoff is how the reference worker connects again after a stream ended with an error: it waits what a quota
// refusal names in retry_after_ms, waits Initial doubled after each failure up to Max, give or take Jitter of it,
// after an error the protocol says to connect again after, and stops after any other.
type Backoff struct {
	Initial, Max time.Duration
	// Jitter is the share of each wait that is random, either way, from 0 to 1.
	Jitter float64
}

// WithBackoff makes the client connect again after an error, as b says. A new stream starts afresh: it reports
// no call of the one before.
func (c *Client) WithBackoff(b Backoff) *Client {
	c.backoff = &b
	return c
}

// BackoffWorker is ReferenceWorker that connects again as b says.
func BackoffWorker(b Backoff) Worker {
	return func(ctx context.Context, session Session) error { return NewClient(session).WithBackoff(b).Run(ctx) }
}

// Run connects and serves calls until the session stops it, the stream ends or ctx does.
// It returns nil for a stream that it ended itself and whose every message the server took.
func (c *Client) Run(ctx context.Context) error {
	for failures := 0; ; failures++ {
		err := c.runStream(ctx)
		if err == nil || c.backoff == nil || ctx.Err() != nil {
			return err
		}
		wait, again := c.backoff.after(err, failures)
		if !again {
			return err
		}
		if err := pause(ctx, wait); err != nil {
			return err
		}
	}
}

// after returns how long to wait after a stream that ended with err, and whether to connect again.
func (b *Backoff) after(err error, failures int) (time.Duration, bool) {
	st := status.Convert(err)
	var detail *workerv1.ErrorDetail
	for _, d := range st.Details() {
		if found, ok := d.(*workerv1.ErrorDetail); ok {
			detail = found
		}
	}
	if detail == nil {
		return b.wait(failures), st.Code() == codes.Unavailable
	}
	if detail.GetCode() == workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
		return time.Duration(detail.GetRetryAfterMs()) * time.Millisecond, detail.GetRetryAfterMs() > 0
	}
	errs := protocol.Errors()
	i := slices.IndexFunc(errs, func(info protocol.ErrorInfo) bool { return info.Code == detail.GetCode() })
	return b.wait(failures), i >= 0 && errs[i].Reconnect
}

// wait is the backoff after failures failed streams.
func (b *Backoff) wait(failures int) time.Duration {
	d := b.Max
	if failures < 32 {
		d = min(b.Initial<<failures, b.Max)
	}
	// The jitter spreads workers that a gateway dropped together, and needs no secret.
	spread := (rand.Float64()*2 - 1) * b.Jitter //nolint:gosec // G404: jitter of a backoff is not a secret
	return time.Duration(float64(d) * (1 + spread))
}

// runStream is one connection: it serves until the stream ends.
func (c *Client) runStream(ctx context.Context) error {
	conn, err := grpc.NewClient(c.session.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(protocol.MaxServerMessageBytes)))
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = conn.Close() }()

	_, err = tick.Run(ctx, tick.NoLimit, func(ctx context.Context, loops *tick.Group) (tick.None, error) {
		// The readers and the calls end with the session. This cancel is not the one of the group, which
		// would report a call that had not started yet as cut.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		return tick.None{}, c.serve(ctx, &serving{
			worker: workerv1.NewWorkerServiceClient(conn), loops: loops,
			answers: make(chan *workerv1.WorkerMessage), running: make(map[string]*workerv1.TaskAssignment),
			stops: make(map[string]context.CancelFunc), stop: c.session.Stop,
		})
	})
	return err
}

// connection is one stream and what its reader hands on.
type connection struct {
	stream  workerv1.WorkerService_StreamTasksClient
	inbound chan *workerv1.ServerMessage
	ended   chan error
	// leave drops the stream without a close.
	leave context.CancelFunc
}

// serving is what the sending goroutine knows of its stream.
type serving struct {
	connection

	worker workerv1.WorkerServiceClient
	loops  *tick.Group

	// former is the stream before this one until the server has answered on this one.
	former *connection

	// answers are the results of the calls, and running are those that have not sent one yet. Both outlive a
	// stream.
	answers chan *workerv1.WorkerMessage
	running map[string]*workerv1.TaskAssignment
	// stops end the handlers of the running calls.
	stops  map[string]context.CancelFunc
	tokens protocol.TokenKeeper
	// connected turns true with the server's answer, and closed with the worker's close.
	connected, closed bool
	// stop tells the worker to close. It is nil while the server has still to confirm a drain, because a
	// call may be on its way that this stream has to answer.
	stop <-chan struct{}
}

// connect opens a stream and registers on it with the calls that run. A stream before it stays open until
// the server has answered: a server that sees it end first gives those calls up.
func (c *Client) connect(ctx context.Context, s *serving) error {
	ctx, leave := context.WithCancel(ctx)
	stream, err := s.worker.StreamTasks(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+c.session.APIKey)))
	if err != nil {
		leave()
		return fmt.Errorf("open stream: %w", err)
	}
	if s.stream != nil {
		former := s.connection
		s.former = &former
	}
	s.connection = connection{stream: stream, inbound: make(chan *workerv1.ServerMessage), ended: make(chan error, 1), leave: leave}
	s.connected, s.tokens = false, protocol.TokenKeeper{}
	opened := s.connection
	s.loops.Go("conformance reader", func(context.Context) (tick.None, error) {
		for {
			msg, err := opened.stream.Recv()
			if err != nil {
				opened.ended <- err
				return tick.None{}, nil //nolint:nilerr // The end of the stream belongs to serve, and is no failure of the reader.
			}
			select {
			case opened.inbound <- msg:
			case <-ctx.Done():
				return tick.None{}, nil
			}
		}
	})
	return c.send(stream, c.registration(s.running))
}

// serve is the one goroutine that sends on the stream.
func (c *Client) serve(ctx context.Context, s *serving) error {
	if err := c.connect(ctx, s); err != nil {
		return err
	}
	beat := time.NewTicker(c.session.HeartbeatEvery)
	defer beat.Stop()
	reconnect, drain := c.session.Reconnect, c.session.Drain
	for {
		var err error
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-s.ended:
			return s.end(err)
		case <-reconnect:
			reconnect = nil
			err = c.connect(ctx, s)
		case <-drain:
			drain, s.stop = nil, nil
			err = c.send(s.stream, &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Drain{
				Drain: &workerv1.DrainRequest{Reason: "the session is over"},
			}})
		case <-s.stop:
			// The end of the stream says that the server has stored every result sent before.
			s.stop, s.closed = nil, true
			err = s.stream.CloseSend()
		case <-beat.C:
			err = c.beat(s)
		case answer := <-s.ready():
			err = c.answer(s, answer)
		case msg := <-s.inbound:
			err = c.receive(ctx, s, msg)
		}
		if err != nil {
			return err
		}
	}
}

// ready are the answers that can be sent: none before the server knows the worker on this stream.
func (s *serving) ready() <-chan *workerv1.WorkerMessage {
	if !s.connected {
		return nil
	}
	return s.answers
}

func (c *Client) answer(s *serving, answer *workerv1.WorkerMessage) error {
	if s.closed {
		return nil
	}
	s.forget(answer.GetTaskResult().GetAssignmentId())
	return c.send(s.stream, answer)
}

// forget drops a call that has its result.
func (s *serving) forget(assignment string) {
	if stop, ok := s.stops[assignment]; ok {
		stop()
	}
	delete(s.stops, assignment)
	delete(s.running, assignment)
}

// end is what Run returns for a stream that ended with err. A server that has stored every result sent
// before the close ends the stream without an error, which gRPC reports as io.EOF.
func (s *serving) end(err error) error {
	if s.closed && errors.Is(err, io.EOF) {
		return nil
	}
	return fmt.Errorf("the stream ended: %w", err)
}

// beat sends a heartbeat, and before it a renewal of the connection token when one is due.
func (c *Client) beat(s *serving) error {
	if !s.connected || s.closed {
		return nil
	}
	if refresh := s.tokens.Refresh(time.Now()); refresh != nil {
		if err := c.send(s.stream, refresh); err != nil {
			return err
		}
	}
	return c.send(s.stream, heartbeat())
}

// receive takes one message of the server. It acknowledges a call before it starts it.
func (c *Client) receive(ctx context.Context, s *serving, msg *workerv1.ServerMessage) error {
	s.tokens.Receive(msg, time.Now())
	if msg.GetConnected() != nil {
		s.connected = true
		if s.former != nil {
			s.former.leave()
			s.former = nil
		}
	}
	if msg.GetDrainConfirmed() != nil {
		s.stop = c.session.Stop
	}
	// The call runs until its handler has returned, and the server refuses the result it may still send.
	if stop, ok := s.stops[msg.GetCancelTask().GetAssignmentId()]; ok {
		stop()
	}
	task := msg.GetTaskAssignment()
	if task == nil || s.closed {
		return nil
	}
	if err := c.send(s.stream, acknowledge(task)); err != nil {
		return err
	}
	called, stop := context.WithCancel(ctx)
	s.running[task.GetAssignmentId()], s.stops[task.GetAssignmentId()] = task, stop
	s.loops.Go("conformance call", func(context.Context) (tick.None, error) {
		select {
		case s.answers <- c.call(called, task):
		case <-ctx.Done():
		}
		return tick.None{}, nil
	})
	return nil
}

func (c *Client) send(stream workerv1.WorkerService_StreamTasksClient, msg *workerv1.WorkerMessage) error {
	if c.edit != nil {
		msg = c.edit(msg)
	}
	if msg == nil {
		return nil
	}
	// io.EOF says that the stream has ended, and ended says why.
	if err := stream.Send(msg); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("send: %w", err)
	}
	return nil
}

func (c *Client) registration(running map[string]*workerv1.TaskAssignment) *workerv1.WorkerMessage {
	inFlight := make([]*workerv1.InFlightTask, 0, len(running))
	for _, task := range running {
		inFlight = append(inFlight, &workerv1.InFlightTask{
			RunId:           task.GetRunId(),
			AssignmentId:    task.GetAssignmentId(),
			Attempt:         task.GetAttempt(),
			ClaimGeneration: task.GetClaimGeneration(),
			Status:          statusRunning,
		})
	}
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: &workerv1.WorkerRegistration{
		WorkerId:        c.session.WorkerID,
		Name:            "conformance",
		Queues:          []string{c.session.Queue},
		JobSlugs:        []string{c.session.JobSlug},
		SdkVersion:      "reference",
		SdkLanguage:     "go",
		Hostname:        "conformance",
		SlotsTotal:      1,
		SlotsAvailable:  int32(1 - min(len(running), 1)),
		ProtocolVersion: c.session.ProtocolVersion,
		InFlightTasks:   inFlight,
	}}}
}

func heartbeat() *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{
		Heartbeat: &workerv1.Heartbeat{SlotsAvailable: 1, SentAt: timestamppb.Now()},
	}}
}

func acknowledge(task *workerv1.TaskAssignment) *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Ack{
		Ack: &workerv1.Acknowledged{Id: task.GetRunId(), AssignmentId: task.GetAssignmentId()},
	}}
}

// call runs one assignment and returns its result.
func (c *Client) call(ctx context.Context, task *workerv1.TaskAssignment) *workerv1.WorkerMessage {
	started := time.Now()
	answer, err := c.session.Handle(ctx, int(task.GetAttempt()), json.RawMessage(task.GetPayloadJson()))
	result := &workerv1.TaskResult{
		RunId:           task.GetRunId(),
		AssignmentId:    task.GetAssignmentId(),
		Attempt:         task.GetAttempt(),
		ClaimGeneration: task.GetClaimGeneration(),
		DurationMs:      time.Since(started).Milliseconds(),
	}
	if err != nil {
		answer = Answer{Error: err.Error()}
	}
	switch {
	case answer.Error == "":
		result.Status, result.OutputJson = statusSuccess, answer.Output
	case answer.NonRetryable:
		result.Status, result.ErrorMessage = statusFailed, answer.Error
		result.FailureReason = workerv1.FailureReason_FAILURE_REASON_NON_RETRYABLE
	default:
		result.Status, result.ErrorMessage = statusFailed, answer.Error
		result.FailureReason = workerv1.FailureReason_FAILURE_REASON_JOB_ERROR
	}
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: result}}
}
