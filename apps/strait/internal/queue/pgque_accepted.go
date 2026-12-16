package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
	"strait/internal/store"
)

// UnpreparedRoutesError names the routes a caller's runs need that this process
// has not set up. Setting a route up takes a connection of its own, which the
// holder of a transaction must not wait for: it rolls back, calls PrepareRoutes
// and starts again.
type UnpreparedRoutesError struct{ RouteKeys []string }

func (e *UnpreparedRoutesError) Error() string {
	return "queue routes are not set up: " + strings.Join(e.RouteKeys, ", ")
}

// UnpreparedRouteKeys returns the routes to set up, for a caller that cannot import this package.
func (e *UnpreparedRoutesError) UnpreparedRouteKeys() []string {
	return append([]string(nil), e.RouteKeys...)
}

// CheckRunRoutes returns an *UnpreparedRoutesError unless every route the queued
// runs need is set up. It reads on tx and writes nothing.
func (q *PgQueQueue) CheckRunRoutes(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	normalizePgQueEnqueueStatuses(runs)
	ready, _, err := q.readyRunsForEvents(ctx, tx, runs)
	if err != nil {
		return err
	}
	var missing []string
	for _, run := range ready {
		if !q.routeState(run.routeKey).configured.Load() && !slices.Contains(missing, run.routeKey) {
			missing = append(missing, run.routeKey)
		}
	}
	if len(missing) > 0 {
		return &UnpreparedRoutesError{RouteKeys: missing}
	}
	return nil
}

// preparedLeaseTokens is how many tokens PrepareLeases leaves in a project's lease: more than
// the runs of a typical step end need, and far below a whole lease, so that tokens a project
// does not spend wait in memory only briefly.
const preparedLeaseTokens = 8

// preparedTokensPerEnd is how many tokens PrepareLeasesFor leaves for each step end of a group:
// a step end enqueues the steps that follow it, and a fork follows with two.
const preparedTokensPerEnd = 2

// PrepareLeases tops up the backpressure lease of each project, so that a transaction that
// begins next takes its tokens from memory and does not lock the project's bucket row until
// it commits. Call it holding no transaction.
func (q *PgQueQueue) PrepareLeases(ctx context.Context, projectIDs []string) {
	for _, projectID := range projectIDs {
		q.runWriter.backpressure.PrepareLease(ctx, projectID, preparedLeaseTokens)
	}
}

// PrepareLeasesFor is PrepareLeases for a transaction that ends several steps of a project
// together: the group enqueues the runs that follow all of its steps in one batch, which can
// take its tokens from the lease only when the lease holds all of them. ends is the number of
// step ends of each project in the group.
func (q *PgQueQueue) PrepareLeasesFor(ctx context.Context, ends map[string]int) {
	for projectID, n := range ends {
		q.runWriter.backpressure.PrepareLease(ctx, projectID, preparedLeaseTokens+preparedTokensPerEnd*max(n-1, 0))
	}
}

// PrepareRoutes sets up routes. Call it holding no transaction.
func (q *PgQueQueue) PrepareRoutes(ctx context.Context, routeKeys []string) error {
	for _, routeKey := range routeKeys {
		state := q.routeState(routeKey)
		if err := q.ensureRouteCached(ctx, state, routeKey, state.queueName); err != nil {
			return fmt.Errorf("prepare route %s: %w", routeKey, err)
		}
	}
	return nil
}

// EnqueueAcceptedBatchInTx does what EnqueueInTx does for every run, in a number
// of round trips that grows with the projects and routes in the batch, not with
// the runs: it claims the keys, spends each project's backpressure tokens, inserts,
// meters and sends the ready events.
//
// Any refusal, a held key too, fails the whole call, so the caller rolls the
// transaction back and enqueues the runs one at a time to learn which one was
// refused.
//
// It never uses a connection besides tx: a route that is not set up yet is an
// *UnpreparedRoutesError.
func (q *PgQueQueue) EnqueueAcceptedBatchInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) (err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.EnqueueAcceptedBatchInTx")
	defer span.End()
	defer func() { markSpanError(span, err) }()

	if len(runs) == 0 {
		return nil
	}
	if err := q.CheckRunRoutes(ctx, tx, runs); err != nil {
		return err
	}
	heldBy, err := q.createRuns(ctx, tx, runs, true)
	if err != nil {
		return err
	}
	if holdsAny(heldBy) {
		return domain.ErrIdempotencyConflict
	}
	return nil
}

// consumeBatchBackpressure spends one token per run, one statement per project.
// Projects are taken in order so that two batches cannot deadlock on them.
func (q *PgQueQueue) consumeBatchBackpressure(ctx context.Context, tx store.DBTX, runs []*domain.JobRun, op string) error {
	if q.runWriter.backpressure == nil {
		return nil
	}
	perProject := map[string]int{}
	for _, run := range runs {
		perProject[run.ProjectID]++
	}
	projectIDs := make([]string, 0, len(perProject))
	for projectID := range perProject {
		projectIDs = append(projectIDs, projectID)
	}
	slices.SortFunc(projectIDs, strings.Compare)
	for _, projectID := range projectIDs {
		if err := q.runWriter.backpressure.consumeForRuns(ctx, tx, projectID, perProject[projectID]); err != nil {
			if errors.Is(err, ErrEnqueueThrottled) {
				return err
			}
			return fmt.Errorf("%s: backpressure: %w", op, err)
		}
	}
	return nil
}
