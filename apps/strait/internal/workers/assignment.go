package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/getsentry/sentry-go"
	oteltrace "go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// errNoAssignmentSecret refuses a task of a job that signs its calls and whose secret the process
// that sends the task cannot find. It is never sent unsigned.
var errNoAssignmentSecret = errors.New("the job's signing secret was not found")

// errAssignmentTooLarge refuses a task whose message is over what a gateway sends. The stream of its
// worker would end over it, on every attempt.
var errAssignmentTooLarge = fmt.Errorf("the payload is too large to be sent to a worker: an assignment has at most %d bytes", protocol.MaxServerMessageBytes)

// maxAssignmentBytes leaves room for the server message around the assignment.
const maxAssignmentBytes = protocol.MaxServerMessageBytes - 16

// callOf is what the process that holds the worker's stream needs from the one that claimed the
// run, whether they are the same or not.
func callOf(ctx context.Context, run *domain.JobRun, job *domain.Job, key string, now time.Time) domain.WorkerCall {
	return domain.WorkerCall{
		JobSlug:        job.Slug,
		Queue:          job.Queue,
		JobVersion:     job.Version,
		Signed:         job.EndpointSigningSecret != "",
		Claim:          run.ClaimGeneration,
		Deadline:       now.Add(time.Duration(assignmentTimeoutSecs(run, job, now)) * time.Second),
		TokenExpiresAt: domain.RunTokenExpiry(run, job.TimeoutSecs, now),
		IdempotencyKey: key,
		EndsAt:         CallDeadlineFromContext(ctx),
		Trace:          traceContext(ctx, run.Metadata),
		PayloadRef:     run.PayloadRef,
		Resume:         ResumeFromContext(ctx),
	}
}

// traceHeaders names the trace context of a call the way an HTTP call does, by the metadata key
// that holds it.
var traceHeaders = map[string]string{
	domain.RunMetadataTraceParent:   "traceparent",
	domain.RunMetadataTraceState:    "tracestate",
	domain.RunMetadataSentryTrace:   sentry.SentryTraceHeader,
	domain.RunMetadataSentryBaggage: sentry.SentryBaggageHeader,
}

// traceContext is the trace context a call carries: the span of ctx, which is in the trace of the run, and the
// Sentry trace stored with the run. With no span in ctx it is the trace the run was stored with. No other
// metadata leaves with a call.
func traceContext(ctx context.Context, metadata map[string]string) map[string]string {
	if !oteltrace.SpanContextFromContext(ctx).IsValid() {
		ctx = store.ContextWithRunTrace(ctx, metadata)
	}
	parent := store.WithRunTrace(ctx, nil)
	var trace map[string]string
	for key, header := range traceHeaders {
		value := metadata[key]
		if key == domain.RunMetadataTraceParent || key == domain.RunMetadataTraceState {
			value = parent[key]
		}
		if value != "" {
			if trace == nil {
				trace = make(map[string]string, len(traceHeaders))
			}
			trace[header] = value
		}
	}
	return trace
}

// assignmentSigner builds the message that gives a task to a worker. The process that holds the
// stream signs it, so neither a run token nor a secret is ever stored with a task.
type assignmentSigner struct {
	jwtSigningKey string
	decryptor     SecretDecryptor
}

func (s assignmentSigner) assignment(task store.GatewayTask, now time.Time) (*workerv1.TaskAssignment, error) {
	call := &task.Call
	payloadRef, err := protocolRef(call.PayloadRef)
	if err != nil {
		return nil, err
	}
	payload := []byte(task.Payload)
	if payloadRef != nil {
		payload = nil
	}
	a := &workerv1.TaskAssignment{
		RunId:          publicRunID(task.RunID),
		JobSlug:        call.JobSlug,
		Queue:          call.Queue,
		PayloadJson:    payload,
		PayloadRef:     payloadRef,
		TimeoutSecs:    wholeSeconds(call.Deadline.Sub(now)),
		TimeoutMs:      wholeMillis(call.Deadline.Sub(now)),
		AssignmentId:   task.ID,
		Attempt:        int32(task.Attempt), //nolint:gosec // an attempt number is small
		IdempotencyKey: call.IdempotencyKey,

		ClaimGeneration: call.Claim,
		Metadata:        call.Trace,
	}
	if !call.EndsAt.IsZero() {
		a.Deadline = timestamppb.New(call.EndsAt)
	}
	if call.Workflow != nil {
		if err := s.workflowAssignment(a, &task, now); err != nil {
			return nil, err
		}
		return sendable(a)
	}

	// The worker's SDK authenticates its calls about the run with this token. A task is never
	// assigned without one: every call would be refused and the run would hang until it timed out.
	if s.jwtSigningKey == "" {
		return nil, errNoRunTokenKey
	}
	signed, err := straitcrypto.SignRunToken(s.jwtSigningKey, straitcrypto.RunTokenClaims{
		Attempt:      task.Attempt,
		Claim:        call.Claim,
		AssignmentID: task.ID,
		Subject:      task.RunID,
	}, call.TokenExpiresAt)
	if err != nil {
		return nil, err
	}
	a.RunTokenJwt = signed

	if err := s.sign(a, &task, now); err != nil {
		return nil, err
	}
	addResume(a, call.Resume)
	return sendable(a)
}

// addResume puts what earlier attempts left on the assignment. It is a help to the code and not its input, so it is
// left out when the message would be too large with it: the call would be refused on every attempt.
func addResume(a *workerv1.TaskAssignment, resume *domain.CallResume) {
	if resume == nil {
		return
	}
	a.LastCheckpointJson, a.PreviousError = resume.Checkpoint, resume.PreviousError
	if len(resume.Checkpoint) > 0 {
		a.CheckpointAt = timestamppb.New(resume.CheckpointAt)
	}
	if proto.Size(a) > maxAssignmentBytes {
		a.LastCheckpointJson, a.CheckpointAt, a.PreviousError = nil, nil, ""
	}
}

// sign signs the assignment like an HTTP call: over the timestamp, the run ID as it is
// sent, and the payload. A payload reference is signed as the JSON document an HTTP call
// sends: key, size and sha256 in this order, without spaces.
func (s assignmentSigner) sign(a *workerv1.TaskAssignment, task *store.GatewayTask, now time.Time) error {
	if task.SigningSecret == "" {
		if task.Call.Signed {
			return errNoAssignmentSecret
		}
		return nil
	}
	payload := a.GetPayloadJson()
	if task.Call.PayloadRef != nil {
		encoded, err := json.Marshal(task.Call.PayloadRef)
		if err != nil {
			return fmt.Errorf("encode payload reference: %w", err)
		}
		payload = encoded
	}
	secret, err := straitcrypto.DecryptField(s.decryptor, task.SigningSecret)
	if err != nil {
		return fmt.Errorf("decrypt endpoint signing secret: %w", err)
	}
	ts := strconv.FormatInt(now.UTC().Unix(), 10)
	a.HmacTimestamp = ts
	a.HmacSignature = straitcrypto.SignRequest([]byte(secret), ts, a.GetRunId(), payload)
	return nil
}

func sendable(a *workerv1.TaskAssignment) (*workerv1.TaskAssignment, error) {
	if proto.Size(a) > maxAssignmentBytes {
		return nil, errAssignmentTooLarge
	}
	return a, nil
}

// wholeMillis is d in milliseconds, rounded up and never zero, which would mean that it is not set.
func wholeMillis(d time.Duration) int64 {
	return max(int64(math.Ceil(float64(d)/float64(time.Millisecond))), 1)
}

// wholeSeconds is d in the whole seconds the protocol carries, rounded up and never zero.
func wholeSeconds(d time.Duration) int32 {
	return int32(min(max(math.Ceil(d.Seconds()), 1), math.MaxInt32))
}
