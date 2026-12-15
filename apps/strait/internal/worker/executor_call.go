package worker

import (
	"context"
	"errors"
	"time"

	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/httputil"
)

// runCallOptions returns what every call for run carries. The idempotency key
// comes from the run alone, so retries, the fallback and a redelivery after a
// crash all send the same one.
// ctx ends with the attempt, and its end is the deadline the call carries.
func runCallOptions(ctx context.Context, run *domain.JobRun) (dispatch.Options, error) {
	key, err := straitcrypto.IdempotencyKey(straitcrypto.IdempotencySubject{ProjectID: run.ProjectID, RunID: run.ID})
	if err != nil {
		return dispatch.Options{}, newSetupError(true, "derive idempotency key: %w", err)
	}
	var deadline time.Time
	if ends, ok := ctx.Deadline(); ok {
		deadline = run.DatabaseTime(ends)
	}
	return dispatch.Options{
		Deadline: deadline,
		Key:      key,
		RunID:    run.ID,
		JobID:    run.JobID,
		Attempt:  run.Attempt,
		Claim:    run.ClaimGeneration,
		Metadata: run.Metadata,

		PayloadRef: run.PayloadRef,
	}, nil
}

// httpCall returns the target and options of one call to endpointURL.
func (e *Executor) httpCall(
	ctx context.Context,
	endpointURL string,
	job *domain.Job,
	run *domain.JobRun,
	headers map[string]string,
) (dispatch.Target, dispatch.Options, error) {
	opts, err := runCallOptions(ctx, run)
	if err != nil {
		return nil, dispatch.Options{}, err
	}
	opts.ResultSchema = job.ResultSchema
	if e.endpointRequireTLS && !httputil.URLIsHTTPS(endpointURL) {
		return nil, dispatch.Options{}, newSetupError(true, "endpoint URL must use https when ENDPOINT_REQUIRE_TLS is enabled")
	}

	signingSecret, err := e.endpointSigningSecret(job)
	if err != nil {
		return nil, dispatch.Options{}, err
	}
	return e.meteredHTTPTarget(&dispatch.HTTPTarget{
		Client:            e.httpClient,
		URL:               endpointURL,
		SigningSecret:     signingSecret,
		RunTokenKey:       e.jwtSigningKey,
		RunTokenExpiresAt: domain.RunTokenExpiry(run, job.TimeoutSecs, time.Now()),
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
	if _, ok := errors.AsType[*dispatch.SetupError](err); ok {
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
