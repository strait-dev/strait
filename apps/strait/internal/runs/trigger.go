package runs

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// Queue is the part of the run queue a trigger writes through. Both methods claim
// the run's idempotency key in the transaction that inserts the run and return
// domain.ErrIdempotencyConflict when another run holds it.
type Queue interface {
	Enqueue(ctx context.Context, run *domain.JobRun) error
	EnqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error
}

// TriggerStore finds the run that holds a key and stores runs that wait for a
// job dependency, which are not enqueued yet.
type TriggerStore interface {
	GetRunByIdempotencyKey(ctx context.Context, jobID, idempotencyKey string) (*domain.JobRun, error)
	CreateRun(ctx context.Context, run *domain.JobRun) error
}

type triggerTxStore interface {
	WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
}

// DeadLetterStore counts dead-lettered runs.
type DeadLetterStore interface {
	DLQDepth(ctx context.Context, projectID, jobID string) (int, error)
	DLQDepthByProject(ctx context.Context, projectID string) (int, error)
}

// DeadLetterLimit refuses new runs while a dead-letter cap is full. It applies
// under the reject overflow policy only; drop_oldest never refuses a trigger.
// A zero maximum means no cap.
type DeadLetterLimit struct {
	Store         DeadLetterStore
	MaxPerJob     int
	MaxPerProject int
}

// Triggerer creates runs.
type Triggerer struct {
	store      TriggerStore
	queue      Queue
	deadLetter DeadLetterLimit
}

// Option configures a Triggerer.
type Option func(*Triggerer)

// WithDeadLetterLimit refuses triggers while the dead-letter cap is full.
func WithDeadLetterLimit(limit DeadLetterLimit) Option {
	return func(t *Triggerer) { t.deadLetter = limit }
}

// NewTriggerer returns a Triggerer. A nil store suits a source that never creates
// a waiting run and treats a held key as already done: a key conflict is then
// returned as domain.ErrIdempotencyConflict.
func NewTriggerer(s TriggerStore, q Queue, opts ...Option) *Triggerer {
	t := &Triggerer{store: s, queue: q}
	for _, opt := range opts {
		opt(t)
	}
	return t
}

// TriggerRequest is one run a source asks for.
type TriggerRequest struct {
	// Run is the run to create. Its status decides how: waiting is stored
	// without the queue, anything else is enqueued.
	Run *domain.JobRun
	// Job, when set, is checked with CheckJob. Sources that decide what to do
	// about a disabled or paused job themselves leave it nil.
	Job *domain.Job
	// Tx joins the caller's transaction. A nil Tx commits the run on its own.
	Tx store.DBTX
	// Deferred marks a run whose trigger was accepted earlier, as a schedule,
	// debounce or batch run is, so the dead-letter cap does not refuse it now.
	Deferred bool
	// Admit runs before a waiting run is stored, in its transaction. Enqueued
	// runs are admitted by the queue.
	Admit func(ctx context.Context, tx store.DBTX) error
}

// TriggerResult is the run a trigger resolved to.
type TriggerResult struct {
	Run *domain.JobRun
	// Existing means Run was created by an earlier trigger with the same key and
	// nothing was written.
	Existing bool
}

// CheckJob reports whether a job accepts new runs. A disabled job is reported as
// disabled even when it is also paused.
func CheckJob(job *domain.Job) error {
	switch {
	case job == nil:
		return ErrJobNotFound
	case !job.Enabled:
		return &InvalidTriggerError{Reason: ReasonJobDisabled}
	case job.Paused:
		return &InvalidTriggerError{Reason: ReasonJobPaused}
	default:
		return nil
	}
}

// Trigger creates the run, or returns the run that already holds its key.
func (t *Triggerer) Trigger(ctx context.Context, req TriggerRequest) (TriggerResult, error) {
	run := req.Run
	if run == nil {
		return TriggerResult{}, errors.New("trigger run: run is nil")
	}
	if req.Job != nil {
		if req.Job.ProjectID != run.ProjectID {
			return TriggerResult{}, ErrJobNotFound
		}
		if err := CheckJob(req.Job); err != nil {
			return TriggerResult{}, err
		}
	}
	if !req.Deferred {
		if err := t.CheckDeadLetterLimit(ctx, run.ProjectID, run.JobID); err != nil {
			if !errors.Is(err, ErrDeadLetterFull) {
				return TriggerResult{}, err
			}
			// A repeated key replays its run even while the cap is full.
			return t.existingOr(ctx, run, err)
		}
	}

	var err error
	switch {
	case run.Status == domain.RunStateWaiting:
		err = t.createWaiting(ctx, req)
	case req.Tx != nil:
		err = t.queue.EnqueueInTx(ctx, req.Tx, run)
	default:
		err = t.queue.Enqueue(ctx, run)
	}
	switch {
	case err == nil:
		return TriggerResult{Run: run}, nil
	case errors.Is(err, domain.ErrIdempotencyConflict):
		return t.existingOr(ctx, run, err)
	default:
		return TriggerResult{}, err
	}
}

// existingOr returns the run holding the key of run, or fallback when none does.
func (t *Triggerer) existingOr(ctx context.Context, run *domain.JobRun, fallback error) (TriggerResult, error) {
	existing, err := t.Existing(ctx, run.JobID, run.IdempotencyKey)
	if err != nil {
		return TriggerResult{}, err
	}
	if existing == nil {
		return TriggerResult{}, fallback
	}
	return TriggerResult{Run: existing, Existing: true}, nil
}

// Existing returns the run that holds a job's idempotency key, or nil. The key
// holds for 24 hours from the first trigger, and for as long as its run is
// unfinished. The body of a later trigger is not compared.
func (t *Triggerer) Existing(ctx context.Context, jobID, idempotencyKey string) (*domain.JobRun, error) {
	if t.store == nil || idempotencyKey == "" {
		return nil, nil
	}
	run, err := t.store.GetRunByIdempotencyKey(ctx, jobID, idempotencyKey)
	if err != nil {
		return nil, fmt.Errorf("find run by idempotency key: %w", err)
	}
	return run, nil
}

// CheckDeadLetterLimit returns ErrDeadLetterFull while the job or its project
// holds as many dead-lettered runs as the cap allows. Sources that accept a
// trigger now and create its run later call it when they accept.
func (t *Triggerer) CheckDeadLetterLimit(ctx context.Context, projectID, jobID string) error {
	limit := t.deadLetter
	if limit.Store == nil {
		return nil
	}
	if limit.MaxPerJob > 0 {
		depth, err := limit.Store.DLQDepth(ctx, projectID, jobID)
		if err != nil {
			return fmt.Errorf("count job dead letters: %w", err)
		}
		if depth >= limit.MaxPerJob {
			return ErrDeadLetterFull
		}
	}
	if limit.MaxPerProject > 0 {
		depth, err := limit.Store.DLQDepthByProject(ctx, projectID)
		if err != nil {
			return fmt.Errorf("count project dead letters: %w", err)
		}
		if depth >= limit.MaxPerProject {
			return ErrDeadLetterFull
		}
	}
	return nil
}

// createWaiting stores a run that is not enqueued yet. The key is claimed in the
// transaction that stores the run, as the queue does for an enqueued one.
func (t *Triggerer) createWaiting(ctx context.Context, req TriggerRequest) error {
	if t.store == nil {
		return errors.New("trigger run: a waiting run needs a store")
	}
	run := req.Run
	create := func(ctx context.Context, tx store.DBTX) error {
		if run.IdempotencyKey != "" && tx != nil {
			heldBy, err := store.ClaimTriggerKey(ctx, tx, store.TriggerKey{
				ProjectID:    run.ProjectID,
				Kind:         store.TriggerKeyJob,
				DefinitionID: run.JobID,
				Key:          run.IdempotencyKey,
			}, run.ID)
			if err != nil {
				return fmt.Errorf("claim idempotency key: %w", err)
			}
			if heldBy != "" {
				return domain.ErrIdempotencyConflict
			}
		}
		if req.Admit != nil {
			if err := req.Admit(ctx, tx); err != nil {
				return err
			}
		}
		return t.store.CreateRun(ctx, run)
	}
	if txStore, ok := t.store.(triggerTxStore); ok && req.Tx == nil {
		return txStore.WithTx(ctx, create)
	}
	return create(ctx, req.Tx)
}
