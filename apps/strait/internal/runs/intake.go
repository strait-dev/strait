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
// counted limits once for the request.
func (t *Triggerer) CreateBatch(ctx context.Context, req IntakeRequest) ([]IntakeResult, error) {
	results := make([]IntakeResult, len(req.Runs))
	if len(req.Runs) == 0 {
		return results, nil
	}
	intake, ok := t.queue.(IntakeQueue)
	if !ok {
		return nil, errors.New("trigger runs: the queue has no run intake")
	}

	heldBy, err := intake.CreateRunsInTx(ctx, req.Tx, req.Runs, req.Throttled)
	if err != nil {
		return nil, err
	}
	var heldKeys []string
	for i, run := range req.Runs {
		if heldBy[i] != "" {
			heldKeys = append(heldKeys, run.IdempotencyKey)
			continue
		}
		results[i] = IntakeResult{Run: store.RunRef{ID: run.ID, State: run.Status}}
	}
	if len(heldKeys) == 0 {
		return results, nil
	}
	scope, err := store.NewProjectScope(req.Runs[0].ProjectID)
	if err != nil {
		return nil, fmt.Errorf("find runs by idempotency key: %w", err)
	}
	holders, err := t.ExistingByKey(ctx, scope, req.Runs[0].JobID, heldKeys)
	if err != nil {
		return nil, err
	}
	for i, run := range req.Runs {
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
