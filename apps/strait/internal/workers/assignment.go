package workers

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// errNoAssignmentSecret refuses a task of a job that signs its calls and whose secret the process
// that sends the task cannot find. It is never sent unsigned.
var errNoAssignmentSecret = errors.New("the job's signing secret was not found")

// callOf is what the process that holds the worker's stream needs from the one that claimed the
// run, whether they are the same or not.
func callOf(run *domain.JobRun, job *domain.Job, key string, now time.Time) domain.WorkerCall {
	return domain.WorkerCall{
		JobSlug:        job.Slug,
		Queue:          job.Queue,
		JobVersion:     job.Version,
		Signed:         job.EndpointSigningSecret != "",
		Claim:          run.ClaimGeneration,
		Deadline:       now.Add(time.Duration(assignmentTimeoutSecs(run, job, now)) * time.Second),
		TokenExpiresAt: domain.RunTokenExpiry(run, job.TimeoutSecs, now),
		IdempotencyKey: key,
	}
}

// assignmentSigner builds the message that gives a task to a worker. The process that holds the
// stream signs it, so neither a run token nor a secret is ever stored with a task.
type assignmentSigner struct {
	jwtSigningKey string
	decryptor     SecretDecryptor
}

func (s assignmentSigner) assignment(task store.GatewayTask, now time.Time) (*workerv1.TaskAssignment, error) {
	call := &task.Call
	a := &workerv1.TaskAssignment{
		RunId:          publicRunID(task.RunID),
		JobSlug:        call.JobSlug,
		Queue:          call.Queue,
		PayloadJson:    task.Payload,
		TimeoutSecs:    wholeSeconds(call.Deadline.Sub(now)),
		TimeoutMs:      wholeMillis(call.Deadline.Sub(now)),
		AssignmentId:   task.ID,
		Attempt:        int32(task.Attempt), //nolint:gosec // an attempt number is small
		IdempotencyKey: call.IdempotencyKey,

		ClaimGeneration: call.Claim,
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

	// The assignment is signed like an HTTP call: over the timestamp, the run ID as it
	// is sent, and the payload.
	if task.SigningSecret == "" {
		if call.Signed {
			return nil, errNoAssignmentSecret
		}
		return a, nil
	}
	secret, err := straitcrypto.DecryptField(s.decryptor, task.SigningSecret)
	if err != nil {
		return nil, fmt.Errorf("decrypt endpoint signing secret: %w", err)
	}
	ts := strconv.FormatInt(now.UTC().Unix(), 10)
	a.HmacTimestamp = ts
	a.HmacSignature = straitcrypto.SignRequest([]byte(secret), ts, a.GetRunId(), task.Payload)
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
