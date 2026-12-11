package workflow

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/queue"
	storepkg "strait/internal/store"
)

// A step transition is one transaction: it locks the workflow run, records the
// finished step, counts it toward its dependents and starts the ones that became
// ready. A crash or a failed statement leaves none of it, so the step is still
// unfinished and the report that finished it can be made again.
//
// Anything that must not happen for a transaction that rolls back, or that may
// fail without failing the transition (a failed statement would abort the
// transaction), is collected with after and runs once it commits.

// transactor is a store that can run a transition in one transaction. A store
// without it, as in unit tests, makes each write on its own.
type transactor interface {
	RunInTx(ctx context.Context, fn func(ctx context.Context, q *storepkg.Queries) error) error
}

// routePreparer is a queue that sets routes up with no transaction held.
type routePreparer interface {
	PrepareRoutes(ctx context.Context, routeKeys []string) error
}

// runTransaction runs a transaction that may enqueue job runs. An enqueue in it
// never creates a queue route, which would wait for a second connection: it rolls
// the transaction back, the route is created, and the transaction runs again.
// fn must start over each time it is called.
func runTransaction(
	ctx context.Context,
	db transactor,
	runs EngineQueue,
	fn func(context.Context, *storepkg.Queries) error,
) error {
	for {
		err := db.RunInTx(ctx, fn)
		var unprepared *queue.UnpreparedRoutesError
		preparer, ok := runs.(routePreparer)
		if !ok || !errors.As(err, &unprepared) {
			return err
		}
		if err := preparer.PrepareRoutes(ctx, unprepared.RouteKeys); err != nil {
			return fmt.Errorf("prepare queue route: %w", err)
		}
	}
}

// leasePreparer is a queue that tops up the rate limit lease of projects with no
// transaction held.
type leasePreparer interface {
	PrepareLeasesFor(ctx context.Context, ends map[string]int)
}

// prepareLeases tops up the rate limit lease of the projects of runs before a
// transition begins. The transition spends tokens from the lease, so it does not
// lock the project's bucket row until its commit, which every other transition
// of the project would wait for.
func (s *StepCallback) prepareLeases(ctx context.Context, runs ...*domain.JobRun) {
	if s.effects != nil || heldTransaction(ctx) {
		return
	}
	preparer, ok := s.runQueue().(leasePreparer)
	if !ok {
		return
	}
	ends := make(map[string]int)
	for _, run := range runs {
		if run.ProjectID != "" {
			ends[run.ProjectID]++
		}
	}
	preparer.PrepareLeasesFor(ctx, ends)
}

// txRunQueue creates and requeues job runs on a transaction the caller holds.
type txRunQueue interface {
	EnqueueInTx(ctx context.Context, tx storepkg.DBTX, run *domain.JobRun) error
	EnqueueThrottledBatchInTx(ctx context.Context, tx storepkg.DBTX, runs []*domain.JobRun) error
	RequeuePausedJobRunsInTx(ctx context.Context, tx storepkg.DBTX, workflowRunID string) (int64, error)
}

// boundQueue is the engine's queue inside a transition.
type boundQueue struct {
	queue txRunQueue
	tx    storepkg.DBTX
}

func (b boundQueue) Enqueue(ctx context.Context, run *domain.JobRun) error {
	return b.queue.EnqueueInTx(queue.DeferRouteSetup(ctx), b.tx, run)
}

// EnqueueStarting creates the job run of a step and marks the step running in
// the same statement.
func (b boundQueue) EnqueueStarting(ctx context.Context, run *domain.JobRun, start *storepkg.StepStartWrite) error {
	return b.queue.EnqueueInTx(queue.WithRunWrites(queue.DeferRouteSetup(ctx), start), b.tx, run)
}

func (b boundQueue) EnqueueRuns(ctx context.Context, runs []*domain.JobRun) error {
	return b.queue.EnqueueThrottledBatchInTx(queue.DeferRouteSetup(ctx), b.tx, runs)
}

func (b boundQueue) RequeuePausedJobRuns(ctx context.Context, workflowRunID string) (int64, error) {
	return b.queue.RequeuePausedJobRunsInTx(queue.DeferRouteSetup(ctx), b.tx, workflowRunID)
}

// effects are what a transition does once it has committed.
type effects struct {
	run []func(context.Context)
	// rolledBack run when the transition ends without committing.
	rolledBack []func()
	// decisions are written together: a fan-out holds back one step per child.
	decisions []*domain.WorkflowStepDecision
}

// leaseTokens makes the runs a transition enqueues share one lease from the project's bucket
// instead of taking a token each: the bucket row stays locked until the commit, so a token per
// run serializes every transition of a project on that row. What the lease leaves goes to the
// process once the transition commits.
func (e *effects) leaseTokens(ctx context.Context) context.Context {
	return queue.WithTxEnd(ctx, func(afterCommit, afterRollback func()) bool {
		e.run = append(e.run, func(context.Context) { afterCommit() })
		e.rolledBack = append(e.rolledBack, afterRollback)
		return true
	})
}

func (e *effects) flush(ctx context.Context) {
	for _, fn := range e.run {
		fn(ctx)
	}
}

// transition is what the engine and the callback share: a copy that writes
// inside a transaction holds the effects waiting for its commit.
type transition struct {
	effects *effects
}

// after runs fn once the current transition commits, or now outside one. fn must
// write through the unbound engine or callback, because the transaction is over
// by then.
func (t transition) after(ctx context.Context, fn func(context.Context)) {
	if t.effects == nil {
		fn(ctx)
		return
	}
	t.effects.run = append(t.effects.run, fn)
}

// transact runs fn in one transaction. The effects fn collects run once it
// commits; when it does not, what fn set aside for the commit is given back.
func transact(
	ctx context.Context,
	db transactor,
	runs EngineQueue,
	fn func(context.Context, *storepkg.Queries, transition) error,
) error {
	var pending *effects
	err := runTransaction(ctx, db, runs, func(txCtx context.Context, q *storepkg.Queries) error {
		// This runs again after a serialization failure or an unprepared route.
		pending = &effects{}
		return fn(pending.leaseTokens(txCtx), q, transition{effects: pending})
	})
	if err != nil {
		if pending != nil {
			for _, undo := range pending.rolledBack {
				undo()
			}
		}
		return err
	}
	pending.flush(ctx)
	return nil
}

// bind returns the engine writing through the transaction that ctx carries.
func (e *WorkflowEngine) bind(ctx context.Context, q *storepkg.Queries, in transition) (*WorkflowEngine, error) {
	if e == nil {
		return nil, nil
	}
	bound := *e
	bound.store, bound.transition, bound.unbound = q, in, e
	if runs, ok := e.queue.(txRunQueue); ok {
		tx, ok := storepkg.TxFromContext(ctx)
		if !ok {
			return nil, errors.New("workflow transition: no transaction on the context")
		}
		bound.queue = boundQueue{queue: runs, tx: tx}
	}
	return &bound, nil
}

// inTransition runs fn with an engine whose writes join one transaction. Inside
// a transition already, fn joins it.
func (e *WorkflowEngine) inTransition(ctx context.Context, fn func(context.Context, *WorkflowEngine) error) error {
	db, ok := e.store.(transactor)
	if !ok || e.effects != nil {
		return fn(ctx, e)
	}
	return transact(ctx, db, e.queue, func(ctx context.Context, q *storepkg.Queries, in transition) error {
		bound, err := e.bind(ctx, q, in)
		if err != nil {
			return err
		}
		return fn(ctx, bound)
	})
}

// outside is the engine without the current transition.
func (e *WorkflowEngine) outside() *WorkflowEngine {
	if e.unbound != nil {
		return e.unbound
	}
	return e
}

// bind returns the callback writing through the transaction that ctx carries.
func (s *StepCallback) bind(ctx context.Context, q *storepkg.Queries, in transition) (*StepCallback, error) {
	engine, err := s.engine.bind(ctx, q, in)
	if err != nil {
		return nil, err
	}
	bound := *s
	bound.store, bound.engine, bound.transition, bound.unbound = q, engine, in, s
	return &bound, nil
}

// inTransition runs fn with a callback and engine whose writes join one
// transaction. Inside a transition already, fn joins it.
func (s *StepCallback) inTransition(ctx context.Context, fn func(context.Context, *StepCallback) error) error {
	db, ok := s.store.(transactor)
	if !ok || s.effects != nil {
		return fn(ctx, s)
	}
	return transact(ctx, db, s.runQueue(), func(ctx context.Context, q *storepkg.Queries, in transition) error {
		bound, err := s.bind(ctx, q, in)
		if err != nil {
			return err
		}
		return fn(ctx, bound)
	})
}

// runQueue is the queue a transition of this callback enqueues on, if any.
func (s *StepCallback) runQueue() EngineQueue {
	if s.engine == nil {
		return nil
	}
	return s.engine.queue
}

// outside is the callback without the current transition.
func (s *StepCallback) outside() *StepCallback {
	if s.unbound != nil {
		return s.unbound
	}
	return s
}
