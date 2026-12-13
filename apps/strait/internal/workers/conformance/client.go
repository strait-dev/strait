package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/sourcegraph/conc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// The words of a result's status.
const (
	statusSuccess = "success"
	statusFailed  = "failed"
)

// Client is the reference worker: the smallest client that keeps every rule of the
// worker protocol for one stream. It sends nothing before its registration, beats from
// connected on, acknowledges a call before it runs it, and answers with the identity and
// claim of the assignment.
type Client struct {
	session Session
	// edit changes a message before it is sent, or drops it by returning nil. It is how
	// the self test breaks the client.
	edit func(*workerv1.WorkerMessage) *workerv1.WorkerMessage
}

// NewClient returns a reference worker for one session.
func NewClient(session Session) *Client { return &Client{session: session} }

// ReferenceWorker is Client as a Worker.
func ReferenceWorker(ctx context.Context, session Session) error { return NewClient(session).Run(ctx) }

// Run connects and serves calls until the session stops it, the stream ends or ctx does.
// It returns nil for a stream that it ended itself and whose every message the server took.
func (c *Client) Run(ctx context.Context) error {
	conn, err := grpc.NewClient(c.session.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(protocol.MaxServerMessageBytes)))
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithCancel(ctx)
	var loops conc.WaitGroup
	defer loops.Wait()
	defer cancel()
	stream, err := workerv1.NewWorkerServiceClient(conn).StreamTasks(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+c.session.APIKey)))
	if err != nil {
		return fmt.Errorf("open stream: %w", err)
	}
	inbound, ended := make(chan *workerv1.ServerMessage), make(chan error, 1)
	loops.Go(func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				ended <- err
				return
			}
			select {
			case inbound <- msg:
			case <-ctx.Done():
				return
			}
		}
	})
	return c.serve(ctx, &loops, stream, inbound, ended)
}

// serving is what the sending goroutine knows of its stream.
type serving struct {
	stream  workerv1.WorkerService_StreamTasksClient
	calls   *conc.WaitGroup
	answers chan *workerv1.WorkerMessage
	tokens  protocol.TokenKeeper
	// connected turns true with the server's answer, and closed with the worker's close.
	connected, closed bool
	// stop tells the worker to close. It is nil while the server has still to confirm a drain, because a
	// call may be on its way that this stream has to answer.
	stop <-chan struct{}
}

// serve is the one goroutine that sends on the stream.
func (c *Client) serve(
	ctx context.Context, calls *conc.WaitGroup, stream workerv1.WorkerService_StreamTasksClient,
	inbound <-chan *workerv1.ServerMessage, ended <-chan error,
) error {
	if err := c.send(stream, c.registration()); err != nil {
		return err
	}
	s := &serving{stream: stream, calls: calls, answers: make(chan *workerv1.WorkerMessage), stop: c.session.Stop}
	beat := time.NewTicker(c.session.HeartbeatEvery)
	defer beat.Stop()
	drain := c.session.Drain
	for {
		var err error
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-ended:
			return s.end(err)
		case <-drain:
			drain, s.stop = nil, nil
			err = c.send(stream, &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Drain{
				Drain: &workerv1.DrainRequest{Reason: "the session is over"},
			}})
		case <-s.stop:
			// The end of the stream says that the server has stored every result sent before.
			s.stop, s.closed = nil, true
			err = stream.CloseSend()
		case <-beat.C:
			err = c.beat(s)
		case answer := <-s.answers:
			if !s.closed {
				err = c.send(stream, answer)
			}
		case msg := <-inbound:
			err = c.receive(ctx, s, msg)
		}
		if err != nil {
			return err
		}
	}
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
	s.connected = s.connected || msg.GetConnected() != nil
	if msg.GetDrainConfirmed() != nil {
		s.stop = c.session.Stop
	}
	task := msg.GetTaskAssignment()
	if task == nil || s.closed {
		return nil
	}
	if err := c.send(s.stream, acknowledge(task)); err != nil {
		return err
	}
	s.calls.Go(func() {
		select {
		case s.answers <- c.call(ctx, task):
		case <-ctx.Done():
		}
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

func (c *Client) registration() *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: &workerv1.WorkerRegistration{
		WorkerId:        c.session.WorkerID,
		Name:            "conformance",
		Queues:          []string{c.session.Queue},
		JobSlugs:        []string{c.session.JobSlug},
		SdkVersion:      "reference",
		SdkLanguage:     "go",
		Hostname:        "conformance",
		SlotsTotal:      1,
		SlotsAvailable:  1,
		ProtocolVersion: c.session.ProtocolVersion,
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
