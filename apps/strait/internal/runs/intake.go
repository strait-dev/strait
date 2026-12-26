package runs

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// IntakeQueue writes many runs in the caller's transaction with a number of
// statements that does not grow with them. The runs may be due, scheduled or
// waiting. A run whose idempotency key another run holds is not created, and
// heldBy names that run at its index.
type IntakeQueue interface {
	CreateRunsInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun, throttled bool) (heldBy []string, err error)
}

// keyLookupStore finds the runs that hold many keys of a job in one statement.
type keyLookupStore interface {
	ListRunsByIdempotencyKeys(ctx context.Context, scope store.ProjectScope, jobID string, keys []string) (map[string]store.RunRef, error)
}

// IntakeRequest is the runs one request asks for, all of one job.
type IntakeRequest struct {
	// Runs are the runs to create, built with NewRun. A waiting run is stored
	// and gets no ready event.
	Runs []*domain.JobRun
	// Tx is the transaction the runs are written on. An error leaves it to be
	// rolled back.
	Tx store.DBTX
	// Throttled spends one enqueue token of the project per run that does not
	// wait, as Trigger does. All the tokens are taken or none.
	Throttled bool
}

// IntakeResult is the run one entry of an IntakeRequest resolved to.
type IntakeResult struct {
	Run store.RunRef
	// Existing means another run already held the key and nothing was written.
	Existing bool
}

// CreateBatch is the run intake: it creates the runs of one request together, in
// a fixed number of statements, and answers for each in order. A run whose key is
// held answers with the run that holds it, and so does the second of two runs
// with one key. Any other refusal fails the whole request.
//
// The caller checks the job, the dead-letter cap (CheckDeadLetterLimit) and the
// counted limits once for the request. Runs of more than one project or job are
// refused with ErrMixedBatch before anything is written.
func (t *Triggerer) CreateBatch(ctx context.Context, req IntakeRequest) ([]IntakeResult, error) {
	if len(req.Runs) == 0 {
		return []IntakeResult{}, nil
	}
	if err := checkOneJob(req.Runs); err != nil {
		return nil, err
	}
	intake, ok := t.queue.(IntakeQueue)
	if !ok {
		return nil, errors.New("trigger runs: the queue has no run intake")
	}

	heldBy, err := intake.CreateRunsInTx(ctx, req.Tx, req.Runs, req.Throttled)
	if err != nil {
		return nil, err
	}
	return t.answerIntake(ctx, req.Runs, heldBy)
}

// answerIntake answers for each run with itself, or with the run that holds its key when heldBy names one.
func (t *Triggerer) answerIntake(ctx context.Context, batch []*domain.JobRun, heldBy []string) ([]IntakeResult, error) {
	results := make([]IntakeResult, len(batch))
	var heldKeys []string
	for i, run := range batch {
		if heldBy[i] != "" {
			heldKeys = append(heldKeys, run.IdempotencyKey)
			continue
		}
		results[i] = IntakeResult{Run: store.RunRef{ID: run.ID, State: run.Status}}
	}
	if len(heldKeys) == 0 {
		return results, nil
	}
	scope, err := store.NewProjectScope(batch[0].ProjectID)
	if err != nil {
		return nil, fmt.Errorf("find runs by idempotency key: %w", err)
	}
	holders, err := t.ExistingByKey(ctx, scope, batch[0].JobID, heldKeys)
	if err != nil {
		return nil, err
	}
	for i, run := range batch {
		if heldBy[i] == "" {
			continue
		}
		holder, ok := holders[run.IdempotencyKey]
		if !ok {
			return nil, domain.ErrIdempotencyConflict
		}
		results[i] = IntakeResult{Run: holder, Existing: true}
	}
	return results, nil
}

// checkOneJob refuses runs of more than one project or job: the keys other runs hold are looked up
// for one job, so a run of another job would answer with a conflict or with a run that is not its own.
func checkOneJob(batch []*domain.JobRun) error {
	first := batch[0]
	for i, run := range batch {
		if run.ProjectID != first.ProjectID || run.JobID != first.JobID {
			return &MixedBatchError{Index: i}
		}
	}
	return nil
}

// ExistingByKey is Existing for many keys of a job. A key no run holds is absent
// from the answer.
func (t *Triggerer) ExistingByKey(ctx context.Context, scope store.ProjectScope, jobID string, keys []string) (map[string]store.RunRef, error) {
	if t.store == nil || len(keys) == 0 {
		return map[string]store.RunRef{}, nil
	}
	if lookup, ok := t.store.(keyLookupStore); ok {
		holders, err := lookup.ListRunsByIdempotencyKeys(ctx, scope, jobID, keys)
		if err != nil {
			return nil, fmt.Errorf("find runs by idempotency key: %w", err)
		}
		return holders, nil
	}
	holders := make(map[string]store.RunRef, len(keys))
	for _, key := range keys {
		run, err := t.Existing(ctx, jobID, key)
		if err != nil {
			return nil, err
		}
		if run != nil {
			holders[key] = store.RunRef{ID: run.ID, State: run.Status}
		}
	}
	return holders, nil
}
