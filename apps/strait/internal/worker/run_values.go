package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/dispatch"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
)

// RunValues keeps the payloads and results that are too large for the row of a run. Every method
// returns store.ErrBlobStoreNotConfigured when there is no object storage.
type RunValues interface {
	// TakeResult makes run keep a value it uploaded, before the run ends with it.
	TakeResult(ctx context.Context, run store.ValueOwner, ref domain.ValueRef) error
	// Load returns a value that reader uploaded or refers to.
	Load(ctx context.Context, reader store.ValueOwner, ref domain.ValueRef) ([]byte, error)
	// Save stores data as a value of run, which may not exist yet.
	Save(ctx context.Context, run store.ValueOwner, data []byte) (domain.ValueRef, error)
}

// noValues stands for the values of a server without object storage.
type noValues struct{}

var _ RunValues = noValues{}

func (noValues) TakeResult(context.Context, store.ValueOwner, domain.ValueRef) error {
	return store.ErrBlobStoreNotConfigured
}

func (noValues) Load(context.Context, store.ValueOwner, domain.ValueRef) ([]byte, error) {
	return nil, store.ErrBlobStoreNotConfigured
}

func (noValues) Save(context.Context, store.ValueOwner, []byte) (domain.ValueRef, error) {
	return domain.ValueRef{}, store.ErrBlobStoreNotConfigured
}

func valuesOr(values RunValues) RunValues {
	if values == nil {
		return noValues{}
	}
	return values
}

// takeResult makes run keep the value its code answered with, and notes it on run as the result the
// completion writes. An error that wraps dispatch.ErrBadReference or dispatch.ErrBadResult is the
// answer's own fault; any other may pass, and was tried again for a while already.
//
// The value is the run's before the move that ends it, in a transaction of its own, so a run without
// one costs nothing. When the move then fails the run keeps the value until it is deleted.
func (e *Executor) takeResult(ctx context.Context, run *domain.JobRun, job *domain.Job, ref *domain.ValueRef) error {
	if ref == nil {
		return nil
	}
	if run.PipelineStepRunID != "" {
		return fmt.Errorf("%w: %w", dispatch.ErrBadReference, domain.ErrStepResultRef)
	}
	owner := store.RunValueOwner(run.ProjectID, run.ID)
	err := e.retryRunWrite(ctx, run, func(ctx context.Context) error {
		if len(job.ResultSchema) > 0 {
			output, err := e.values.Load(ctx, owner, *ref)
			if err != nil {
				return err
			}
			if err := dispatch.CheckResult(dispatch.NormalizeResult(output), job.ResultSchema); err != nil {
				return err
			}
		}
		return e.values.TakeResult(ctx, owner, *ref)
	})
	if valueLost(err) || errors.Is(err, store.ErrRunNotFound) {
		return fmt.Errorf("%w: %w", dispatch.ErrBadReference, err)
	}
	if err != nil {
		return fmt.Errorf("take the result of a run: %w", err)
	}
	run.ResultRef = ref
	return nil
}

// storeResultTimeout bounds how long the end of a run waits for object storage to take its result.
const storeResultTimeout = 10 * time.Second

// storeResult moves a result that is too large for the row of its run to object storage and notes the
// reference on run, as takeResult does. It reports false while the row has to hold it: it is small, or
// the run is a step of a pipeline, which reads results from the row. A result that cannot be stored
// stays in the row too, as on a server without object storage, for a run never fails or repeats
// because of where its result is kept.
func (e *Executor) storeResult(ctx context.Context, run *domain.JobRun, output json.RawMessage) bool {
	if len(output) <= domain.InlineValueLimit || run.PipelineStepRunID != "" || run.Status.IsTerminal() {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, storeResultTimeout)
	defer cancel()
	owner := store.RunValueOwner(run.ProjectID, run.ID)
	ref, err := e.values.Save(ctx, owner, output)
	if err == nil {
		err = e.values.TakeResult(ctx, owner, ref)
	}
	if err != nil {
		if !errors.Is(err, store.ErrBlobStoreNotConfigured) {
			e.logger.Warn("large result kept in the run's row: object storage did not take it",
				"run_id", run.ID, "job_id", run.JobID, "size", len(output), "error", err)
		}
		return false
	}
	run.ResultRef = &ref
	return true
}

// checkRowResult returns dispatch.ErrUnstorableResult for a result that the row of a run cannot
// hold. Such a result in object storage is fine, so this comes after storeResult.
func checkRowResult(output json.RawMessage) error {
	if len(output) == 0 {
		return nil
	}
	if err := domain.CheckStorableJSON(output); err != nil {
		return fmt.Errorf("%w: %w", dispatch.ErrUnstorableResult, err)
	}
	return nil
}

// valueLost reports an error about a value that no repeat changes.
func valueLost(err error) bool {
	_, wrong := errors.AsType[*store.BigValueIntegrityError](err)
	return wrong || errors.Is(err, store.ErrBlobNotFound) || errors.Is(err, store.ErrBlobStoreNotConfigured) ||
		errors.Is(err, store.ErrInvalidValueOwner)
}

// checkedAnswer turns a success that the run may not end with into a failure, as dispatch.Call does for
// an HTTP answer. An error means that this is not known yet, and the answer has to stay.
func (e *Executor) checkedAnswer(ctx context.Context, run *domain.JobRun, job *domain.Job, r workertask.Result) (workertask.Result, error) {
	if !r.Succeeded() {
		return r, nil
	}
	ref, err := r.OutputRef()
	switch {
	case err != nil:
		err = fmt.Errorf("%w: %w", dispatch.ErrBadReference, err)
	case ref != nil:
		err = e.takeResult(ctx, run, job, ref)
	default:
		err = dispatch.CheckResult(r.Output, job.ResultSchema)
	}
	if err == nil && ref == nil {
		if e.storeResult(ctx, run, r.Output) {
			document, marshalErr := json.Marshal(run.ResultRef)
			if marshalErr != nil {
				return r, fmt.Errorf("marshal result reference: %w", marshalErr)
			}
			r.Status, r.Output = workertask.StatusReference, document
		} else {
			err = checkRowResult(r.Output)
		}
	}
	if err != nil && isBadAnswer(err) {
		return workertask.Result{AssignmentID: r.AssignmentID, Status: string(domain.RunStateFailed), Error: err.Error()}, nil
	}
	return r, err
}

// inlineOutput is the output of a success, or nil when it is a reference.
func inlineOutput(r workertask.Result) json.RawMessage {
	if r.Status == workertask.StatusReference {
		return nil
	}
	return r.Output
}
