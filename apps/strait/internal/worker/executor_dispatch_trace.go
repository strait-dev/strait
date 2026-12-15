package worker

import (
	"context"
	"errors"
	"net/http/httptrace"
	"sync"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
)

type httpDispatchTraceRecorder struct {
	mu            sync.Mutex
	dispatchStart time.Time
	connectStart  time.Time
	connectDone   time.Time
	gotFirstByte  time.Time
}

func newHTTPDispatchTraceRecorder(dispatchStart time.Time) *httpDispatchTraceRecorder {
	return &httpDispatchTraceRecorder{dispatchStart: dispatchStart}
}

func (r *httpDispatchTraceRecorder) clientTrace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		ConnectStart: func(string, string) {
			r.recordConnectStart(time.Now())
		},
		ConnectDone: func(string, string, error) {
			r.recordConnectDone(time.Now())
		},
		GotFirstResponseByte: func() {
			r.recordFirstByte(time.Now())
		},
	}
}

func (r *httpDispatchTraceRecorder) recordConnectStart(at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.connectStart = at
}

func (r *httpDispatchTraceRecorder) recordConnectDone(at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.connectDone = at
}

func (r *httpDispatchTraceRecorder) recordFirstByte(at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gotFirstByte = at
}

func (r *httpDispatchTraceRecorder) executionTrace(gotLastByte time.Time) *domain.ExecutionTrace {
	r.mu.Lock()
	connectStart := r.connectStart
	connectDone := r.connectDone
	gotFirstByte := r.gotFirstByte
	r.mu.Unlock()

	execTrace := &domain.ExecutionTrace{}
	if !connectStart.IsZero() && !connectDone.IsZero() {
		execTrace.ConnectMs = durationMillisecondsAtLeastOne(connectDone.Sub(connectStart))
	}
	if !gotFirstByte.IsZero() {
		base := r.dispatchStart
		if !connectDone.IsZero() {
			base = connectDone
		}
		execTrace.TtfbMs = durationMillisecondsAtLeastOne(gotFirstByte.Sub(base))
		execTrace.TransferMs = durationMillisecondsAtLeastOne(gotLastByte.Sub(gotFirstByte))
	}
	execTrace.DispatchMs = execTrace.ConnectMs + execTrace.TtfbMs + execTrace.TransferMs
	return execTrace
}

func (e *Executor) tracedDispatch(ctx context.Context, job *domain.Job, run *domain.JobRun) (dispatch.Result, *domain.ExecutionTrace, error) {
	traceRecorder := newHTTPDispatchTraceRecorder(time.Now())

	tracedCtx := httptrace.WithClientTrace(ctx, traceRecorder.clientTrace())

	inputs, err := e.dispatchInputs(tracedCtx, job, run)
	if err != nil {
		return dispatch.Result{}, nil, err
	}

	target, opts, err := e.httpCall(tracedCtx, job.EndpointURL, job, run, buildDispatchHeaders(run, inputs.secrets, inputs.checkpoint))
	if err != nil {
		return dispatch.Result{}, nil, err
	}

	if err := e.recordCall(tracedCtx, run, store.CallPrimary); err != nil {
		if errors.Is(err, domain.ErrRunCanceled) {
			return dispatch.Result{}, nil, err
		}
		// Nothing was sent, so the run waits like one whose inputs could not be read.
		return dispatch.Result{}, nil, newSetupError(false, "%w", err)
	}

	result, err := dispatch.Call(tracedCtx, target, run.Payload, opts)
	gotLastByte := time.Now()
	if result.NotSent {
		e.withdrawCall(tracedCtx, run, store.CallPrimary)
	}

	return result, traceRecorder.executionTrace(gotLastByte), err
}

// dispatchInputs reads what the request headers are built from. Secrets and
// checkpoint live in two independent cache entries and must be resolved
// independently: resume headers depend on the checkpoint being populated on
// every retry attempt, not just retries that also miss the secrets cache. When
// both miss, a store with a batched read serves them in one round trip; a
// failed batch falls back to the separate reads so each keeps its own handling.
//
//nolint:gocognit,cyclop,gocyclo,maintidx // secret and checkpoint cache paths stay together.
func (e *Executor) dispatchInputs(ctx context.Context, job *domain.Job, run *domain.JobRun) (dispatchHeaderInputs, error) {
	secretsKey := dispatchSecretsCacheKey(job)
	if cached, ok := dispatchCacheGet[[]domain.JobSecret](ctx, secretsKey); ok {
		inputs := dispatchHeaderInputs{secrets: cached}
		if run.Attempt > 1 {
			inputs.checkpoint = e.dispatchCheckpoint(ctx, run)
		}
		return inputs, nil
	}
	if run.Attempt <= 1 {
		secrets, err := e.loadDispatchSecrets(ctx, secretsKey, job, func(loadCtx context.Context) ([]domain.JobSecret, error) {
			return e.readJobSecrets(loadCtx, job)
		})
		return dispatchHeaderInputs{secrets: secrets}, err
	}

	checkpointKey := dispatchCheckpointCacheKey(run.ID)
	if cachedCheckpoint, ok := dispatchCacheGet[*domain.RunCheckpoint](ctx, checkpointKey); ok {
		secrets, err := e.loadDispatchSecrets(ctx, secretsKey, job, func(loadCtx context.Context) ([]domain.JobSecret, error) {
			return e.readJobSecrets(loadCtx, job)
		})
		return dispatchHeaderInputs{secrets: secrets, checkpoint: cachedCheckpoint}, err
	}

	var (
		capturedCheckpoint *domain.RunCheckpoint
		checkpointRead     bool
		secretsLoaderRan   bool
	)
	loadSecrets := func(loadCtx context.Context) ([]domain.JobSecret, error) {
		if reader, ok := e.store.(dispatchHeaderBatchReader); ok {
			read, readErr := e.readDispatchHeaderInputs(loadCtx, reader, job, run)
			if readErr == nil {
				secretsLoaderRan = true
				capturedCheckpoint = read.Checkpoint
				checkpointRead = read.CheckpointLoaded
				return read.Secrets, nil
			}
		}
		secretsLoaderRan = true
		secrets, secretErr := e.listJobSecrets(loadCtx, job)
		cp, cpErr := e.readDispatchCheckpoint(loadCtx, run)
		if cpErr {
			capturedCheckpoint = cp
			checkpointRead = true
		}
		return secrets, secretErr
	}
	secrets, err := e.loadDispatchSecrets(ctx, secretsKey, job, loadSecrets)
	inputs := dispatchHeaderInputs{secrets: secrets}
	switch {
	case secretsLoaderRan && checkpointRead:
		inputs.checkpoint = capturedCheckpoint
		if err == nil || capturedCheckpoint != nil {
			dispatchCacheSet(ctx, checkpointKey, capturedCheckpoint)
		}
	case secretsLoaderRan:
		inputs.checkpoint = nil
	default:
		inputs.checkpoint = e.dispatchCheckpoint(ctx, run)
	}
	return inputs, err
}
