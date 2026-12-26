package rest

import (
	"context"
	"encoding/json"
	"time"
)

// maxIdempotencyKeyLength is the maximum allowed length for idempotency keys.
// Keys exceeding this limit are rejected with 400 to protect the DB index.
const maxIdempotencyKeyLength = 256

// Trigger request field bounds, matching the validate tags on TriggerRequest.
const (
	triggerMaxPriority = 10
	triggerMaxTTLSecs  = 2_592_000
	triggerMaxKeyLen   = 256
	triggerMaxAttempts = 100
)

type TriggerRequest struct {
	Payload        json.RawMessage   `json:"payload,omitempty"`
	Tags           map[string]string `json:"tags,omitempty"`
	ScheduledAt    *time.Time        `json:"scheduled_at,omitempty"`
	Priority       int               `json:"priority,omitempty" validate:"min=0,max=10"`
	DryRun         bool              `json:"dry_run,omitempty"`
	TTLSecs        *int              `json:"ttl_secs,omitempty" validate:"omitempty,min=0,max=2592000"`
	ConcurrencyKey string            `json:"concurrency_key,omitempty" validate:"max=256"`
	DebounceKey    string            `json:"debounce_key,omitempty" validate:"max=256"`
	BatchKey       string            `json:"batch_key,omitempty" validate:"max=256"`
	// DebugMode starts the run with debug capture on, as PATCH /v2/runs/{run_id}
	// would. It applies to a run created by this request; a debounced or
	// batched trigger creates its run later and does not carry it.
	DebugMode bool `json:"debug_mode,omitempty"`
	// MaxAttempts is the attempt budget of this run, in place of the job's. Like
	// DebugMode, a debounced or batched trigger does not carry it.
	MaxAttempts int `json:"max_attempts,omitempty" validate:"omitempty,min=1,max=100"`
	// RunTimeoutSecs bounds this whole run, retries and waits included, in place
	// of the job's run timeout. Zero keeps the job's. Like DebugMode, a
	// debounced or batched trigger does not carry it.
	RunTimeoutSecs int `json:"run_timeout_secs,omitempty" validate:"omitempty,min=0,max=2592000"`
	// TimeoutSecs shortens each attempt of this run, in place of the job's timeout_secs. Zero
	// keeps the job's. Adaptive timeouts do not stretch it. Like DebugMode, a debounced or
	// batched trigger does not carry it. checkAttemptTimeout bounds it, which answers 400.
	TimeoutSecs int `json:"timeout_secs,omitempty" doc:"Attempt timeout of this run in seconds, in place of the job's. 0 keeps the job's. A value above the job's timeout_secs or the run timeout answers 400."`
	// Version pins the run to one version of the job instead of the current one.
	Version int `json:"version,omitempty" validate:"omitempty,min=1"`
}

// maxAttemptTimeoutSecs bounds the attempt timeout of a job, and so of its runs.
const maxAttemptTimeoutSecs = 24 * 60 * 60

type TriggerJobInput struct {
	JobID           string `path:"job_id"`
	IdempotencyKey  string `header:"Idempotency-Key"`
	XIdempotencyKey string `header:"X-Idempotency-Key" doc:"The older name of Idempotency-Key, read only without it."`
	Traceparent     string `header:"Traceparent" maxLength:"256"`
	Tracestate      string `header:"Tracestate" maxLength:"8192"`
	SentryTrace     string `header:"Sentry-Trace" maxLength:"8192"`
	Baggage         string `header:"Baggage" maxLength:"8192"`
	// The handler validates the request fields in validateTriggerJobInput,
	// with the same bounds and error shape, so the generic validator skips it.
	Body TriggerRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

type TriggerJobOutput struct {
	Body triggeredJob
}

func (s *Server) handleTriggerJob(ctx context.Context, input *TriggerJobInput) (*TriggerJobOutput, error) {
	job, err := s.loadTriggerJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}

	req := input.Body
	if err := s.validateTriggerJobInput(input, &req); err != nil {
		return nil, err
	}

	if large := largePayloadOf(ctx, 0); large != nil {
		req.Payload = large.document
	}

	if req.DryRun {
		return s.handleTriggerDryRun(ctx, job.ID, req)
	}
	job, err = s.pinTriggerVersion(ctx, job, req.Version)
	if err != nil {
		return nil, err
	}
	if err := checkAttemptTimeout("timeout_secs", job, req.TimeoutSecs, req.RunTimeoutSecs); err != nil {
		return nil, err
	}

	state, idempotencyHit, err := s.prepareTriggerRequest(ctx, input, job, req)
	if err != nil {
		return nil, err
	}
	if idempotencyHit != nil || state == nil {
		return nil, idempotencyHit
	}

	if output, handled, err := s.absorbTrigger(ctx, input, state); err != nil || handled {
		return output, err
	}

	output, err := s.handleImmediateTrigger(ctx, input, state)
	return output, replayOr(ctx, s, state, err)
}

// absorbTrigger answers a trigger that creates no run of its own now: a
// duplicate, or one a debounce or batch window holds.
func (s *Server) absorbTrigger(ctx context.Context, input *TriggerJobInput, state *triggerRequestState) (*TriggerJobOutput, bool, error) {
	if output, err := s.triggerDedupOutput(ctx, state); err != nil || output != nil {
		return output, true, err
	}
	if large := state.large; large != nil && (large.ref == nil || state.job.DebounceWindowSecs > 0 || state.job.BatchWindowSecs > 0) {
		return nil, true, errTriggerMoved()
	}
	if output, handled, err := s.handleDebounceTrigger(ctx, state); err != nil || handled {
		return output, true, err
	}
	return s.handleBatchTrigger(ctx, input, state)
}
