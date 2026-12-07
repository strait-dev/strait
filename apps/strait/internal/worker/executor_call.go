package worker

import (
	"context"
	"errors"
	"time"

	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch"
	"strait/internal/domain"
)

// runTokenGrace is how long a run token outlives the job timeout, so a callback
// sent at the end of an attempt is still accepted.
const runTokenGrace = 60 * time.Second

// runCallOptions returns what every call for run carries. The idempotency key
// comes from the run alone, so retries, the fallback and a redelivery after a
// crash all send the same one.
func runCallOptions(run *domain.JobRun) (dispatch.Options, error) {
	key, err := straitcrypto.IdempotencyKey(straitcrypto.IdempotencySubject{ProjectID: run.ProjectID, RunID: run.ID})
	if err != nil {
		return dispatch.Options{}, newSetupError(true, "derive idempotency key: %w", err)
	}
	return dispatch.Options{
		Key:      key,
		RunID:    run.ID,
		JobID:    run.JobID,
		Attempt:  run.Attempt,
		Claim:    run.ClaimGeneration,
		Metadata: run.Metadata,
	}, nil
}

// httpCall returns the target and options of one call to endpointURL.
func (e *Executor) httpCall(
	endpointURL string,
	job *domain.Job,
	run *domain.JobRun,
	headers map[string]string,
) (dispatch.Target, dispatch.Options, error) {
	opts, err := runCallOptions(run)
	if err != nil {
		return nil, dispatch.Options{}, err
	}
	opts.ResultSchema = job.ResultSchema

	signingSecret, err := e.endpointSigningSecret(job)
	if err != nil {
		return nil, dispatch.Options{}, err
	}
	// A retry can start after the start deadline, which then no longer bounds the token.
	now := time.Now()
	expiresAt := now.Add(time.Duration(job.TimeoutSecs)*time.Second + runTokenGrace)
	if run.ExpiresAt != nil && run.ExpiresAt.After(now) {
		expiresAt = *run.ExpiresAt
	}

	return e.meteredHTTPTarget(&dispatch.HTTPTarget{
		Client:            e.httpClient,
		URL:               endpointURL,
		SigningSecret:     signingSecret,
		RunTokenKey:       e.jwtSigningKey,
		RunTokenExpiresAt: expiresAt,
		Header:            headers,
	}), opts, nil
}

// meteredHTTPTarget records the executor's dispatch metrics around each call.
func (e *Executor) meteredHTTPTarget(next dispatch.Target) dispatch.Target {
	return meteredTarget{executor: e, next: next}
}

type meteredTarget struct {
	executor *Executor
	next     dispatch.Target
}

// Send delegates and records the outcome.
func (m meteredTarget) Send(ctx context.Context, payload []byte, opts dispatch.Options) (dispatch.Result, error) {
	recordDispatchPayloadBytes(ctx, dispatchModeHTTP, len(payload))
	result, err := m.next.Send(ctx, payload, opts)
	m.executor.recordHTTPCall(ctx, result, err)
	return result, err
}

func (e *Executor) recordHTTPCall(ctx context.Context, result dispatch.Result, err error) {
	var setupErr *dispatch.SetupError
	if errors.As(err, &setupErr) {
		return
	}
	if result.StatusCode == 0 {
		if e.metrics != nil {
			e.metrics.DispatchErrors.Add(ctx, 1)
		}
	} else {
		recordDispatchResponseStatus(ctx, dispatchModeHTTP, result.StatusCode)
	}
	if err != nil {
		recordDispatchAttemptWithReason(ctx, dispatchModeHTTP, dispatchOutcomeError, runFailureReason(err))
		return
	}
	recordDispatchAttempt(ctx, dispatchModeHTTP, dispatchOutcomeSuccess)
}
