package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
)

type pgQueWorkerRouteScanner func(routeKey string, remaining int) ([]domain.JobRun, error)

func (q *PgQueQueue) Dequeue(ctx context.Context) (*domain.JobRun, error) {
	runs, err := q.DequeueN(ctx, 1)
	if err != nil || len(runs) == 0 {
		return nil, err
	}
	return &runs[0], nil
}

func (q *PgQueQueue) DequeueN(ctx context.Context, n int) ([]domain.JobRun, error) {
	return q.dequeueFromRoute(ctx, n, pgQueHTTPRouteKey, pgQueClaimFilter{
		ExecutionMode: domain.ExecutionModeHTTP,
	})
}

func (q *PgQueQueue) DequeueNByProject(ctx context.Context, n int, projectID string) ([]domain.JobRun, error) {
	return q.dequeueFromRoute(ctx, n, pgQueHTTPRouteKey, pgQueClaimFilter{
		ProjectID:     projectID,
		ExecutionMode: domain.ExecutionModeHTTP,
	})
}

// DequeueNForWorkerQueues claims up to n runs of the queues, whatever queue they are of.
func (q *PgQueQueue) DequeueNForWorkerQueues(ctx context.Context, n int, queues []domain.WorkerQueueRef) ([]domain.JobRun, error) {
	return q.DequeueForWorkerSlots(ctx, n, domain.WorkerQueueAvailability{Queues: queues, SlotsAvailable: n})
}

// DequeueForWorkerSlots claims up to n runs that the open slots can take: of each queue no more than its
// workers have room for. It counts what it claims in slots.Free, which the caller hands over.
func (q *PgQueQueue) DequeueForWorkerSlots(ctx context.Context, n int, slots domain.WorkerQueueAvailability) ([]domain.JobRun, error) {
	n = min(n, slots.SlotsAvailable)
	refs := normalizePgQueWorkerQueueRefs(slots.Queues)
	if n <= 0 || len(refs) == 0 {
		return nil, nil
	}
	routes, err := q.workerRouteKeys(ctx, refs)
	if err != nil {
		return nil, err
	}
	filter := pgQueClaimFilter{
		ExecutionMode: domain.ExecutionModeWorker,
		WorkerRefs:    refs,
		workerRefArgs: workerQueueRefArgsFromNormalized(refs),
	}
	return q.scanWorkerRoutes(routes, n, func(routeKey string, remaining int) ([]domain.JobRun, error) {
		ref, ok := pgQueWorkerRouteRef(routeKey)
		if !ok {
			// A route whose names cannot be told apart is held to the total alone.
			return q.dequeueFromRoute(ctx, remaining, routeKey, filter)
		}
		// None is asked for when the queue has no room, and the scan goes on with the next.
		claimed, err := q.dequeueFromRoute(ctx, min(remaining, slots.Room(ref)), routeKey, filter)
		slots.Take(ref, len(claimed))
		for i := range claimed {
			claimed[i].WorkerRoute = ref
		}
		return claimed, err
	})
}

// TakeUnseen reports whether a claim since the last call ended with runs in hand before it read a tick begun
// after it did, so that events committed by then may wait for another claim. A claim that holds runs does not
// wait for such a tick, and the wake of those events is spent.
func (q *PgQueQueue) TakeUnseen() bool { return q.unseen.Swap(false) }

func (q *PgQueQueue) scanWorkerRoutes(
	routes []string,
	n int,
	scan pgQueWorkerRouteScanner,
) ([]domain.JobRun, error) {
	if n <= 0 || len(routes) == 0 {
		return nil, nil
	}
	if len(routes) == 1 {
		return scan(routes[0], n)
	}
	var claimed []domain.JobRun
	start := q.nextWorkerRouteStart(len(routes))
	for i := range routes {
		if len(claimed) >= n {
			break
		}
		routeKey := routes[(start+i)%len(routes)]
		batch, err := scan(routeKey, n-len(claimed))
		if err != nil {
			return claimed, err
		}
		claimed = append(claimed, batch...)
	}
	return claimed, nil
}

func (q *PgQueQueue) dequeueFromRoute(
	ctx context.Context, n int, routeKey string, filter pgQueClaimFilter,
) (claimed []domain.JobRun, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.PgQueDequeue")
	defer span.End()
	defer func() { markSpanError(span, err) }()

	if n <= 0 {
		return nil, nil
	}
	start := time.Now()
	defer func() { recordClaimDuration(ctx, time.Since(start), len(claimed), err) }()
	state := q.routeState(routeKey)
	queueName := state.queueName

	if err := q.ensureRouteCached(ctx, state, routeKey, queueName); err != nil {
		return nil, err
	}

	return q.fillFromRoute(ctx, state, n, filter, start)
}

// fillFromRoute claims slice after slice of the route's batches until it holds n runs or
// finds no more. since is when the claim began.
func (q *PgQueQueue) fillFromRoute(
	ctx context.Context, state *pgQueRouteState, n int, filter pgQueClaimFilter, since time.Time,
) (claimed []domain.JobRun, err error) {
	// claimed is not sized by n: a run is several hundred bytes and most scans
	// of an idle route claim nothing.
	size := n
	emptyAttempts := 0
	for batchScan := 0; batchScan < pgQueMaxDequeueFillBatches && len(claimed) < n && emptyAttempts < pgQueMaxAttempts; batchScan++ {
		request := pgQueSliceRequest{
			Size: size, ProjectID: filter.ProjectID, Partitions: q.cfg.Partitions, Holding: len(claimed) > 0, Since: since,
		}
		reservation, err := q.reserveFromActiveBatch(ctx, state, state.queueName, request)
		if err != nil {
			return q.endClaimOnError(ctx, claimed, pgQueFillStopped, err)
		}
		if reservation.Batch == nil {
			return claimed, nil
		}

		q.nackReserved(ctx, reservation.Batch.BatchID, reservation.Invalid, pgQueReturnInvalid)
		step, err := q.claimReservation(ctx, state, reservation, n-len(claimed), &request, filter)
		claimed = append(claimed, step.claimed...)
		if err != nil {
			return q.endClaimOnError(ctx, claimed, step.failure, err)
		}
		switch {
		case len(step.claimed) > 0:
			size = n - len(claimed)
			emptyAttempts = 0
		case step.raced:
			// Another process won these runs. What it left is tried next.
			size = n
		case reservation.More:
			// The front of the batch is blocked, as by a job at its limit. Growing
			// the slice reaches the runs behind it in a few scans, and all of them
			// together cost no more than one scan of the batch.
			size = min(size*pgQueBlockedSliceGrowth, pgQueReceiveAll)
		default:
			size = n - len(claimed)
			emptyAttempts++
		}
	}
	return claimed, nil
}

// recordClaimDuration times one claim from a route. The route names a customer's
// queue, so it is not a label.
func recordClaimDuration(ctx context.Context, took time.Duration, claimed int, err error) {
	m, metricsErr := Metrics()
	if metricsErr != nil {
		return
	}
	result := "empty"
	switch {
	case err != nil:
		result = "error"
	case claimed > 0:
		result = "claimed"
	}
	m.ClaimDuration.Record(ctx, took.Seconds(), metric.WithAttributes(attribute.String("result", result))) //nolint:nilaway // Metrics returns a non-nil value whenever its error is nil
}

// pgQueBlockedSliceGrowth is how much larger the next slice is after one that nothing
// could be claimed from.
const pgQueBlockedSliceGrowth = 4

const pgQueFillStopped = "pgque dequeue fill stopped after partial claim"

// endClaimOnError returns the runs already claimed, which the caller must run, and
// the error only when there are none.
func (q *PgQueQueue) endClaimOnError(ctx context.Context, claimed []domain.JobRun, msg string, err error) ([]domain.JobRun, error) {
	if len(claimed) > 0 {
		q.logBackgroundError(ctx, "dequeue_fill", msg, err)
		return claimed, nil
	}
	return nil, err
}

// pgQueFillStep is what one slice of a batch added to a claim.
type pgQueFillStep struct {
	claimed []domain.JobRun
	// failure is logged when the step ends with an error after a partial claim.
	failure string
	// raced says the step claimed nothing because its runs were gone, and others are left.
	raced bool
}

// claimReservation claims up to n runs of a reserved slice and finishes the reservation.
func (q *PgQueQueue) claimReservation(
	ctx context.Context, state *pgQueRouteState,
	reservation pgQueBatchReservation, n int, request *pgQueSliceRequest, filter pgQueClaimFilter,
) (pgQueFillStep, error) {
	if len(reservation.Candidates) == 0 {
		err := q.finishBatchReservation(ctx, state, reservation.Batch, pgQueLeftovers{})
		return pgQueFillStep{failure: "pgque empty batch finish failed after partial claim"}, err
	}

	result, claimErr := q.claimBatch(ctx, state.queueName, reservation.Candidates, n, filter)
	foreign, waiting := lo.FilterReject(result.Waiting, func(c pgQueCandidate, _ int) bool { return request.leaves(&c) })
	left := pgQueLeftovers{Ready: foreign}
	switch {
	case claimErr != nil:
		left.Ready = reservation.Candidates
	case len(result.Claimed) >= n || result.Lost > 0:
		// A claim that lost runs picked some that another process then took, so it
		// says nothing about the others. The events of the lost runs are gone, so
		// trying again ends.
		left.Ready = result.Waiting
	case len(result.Claimed) > 0:
		left.Passed = withoutEarly(waiting)
	default:
		// Nothing in the slice can run now: delay its queued runs so the
		// batch can be acked and later events read.
		q.nackReserved(ctx, reservation.Batch.BatchID, messageIDs(withoutEarly(waiting)), pgQueReturnNotClaimable)
	}
	step := pgQueFillStep{
		claimed: result.Claimed,
		failure: pgQueFillStopped,
		raced:   len(result.Claimed) == 0 && result.Lost > 0 && len(waiting) > 0,
	}
	recordParkedRuns(ctx, parkedByLimit, result.Parked)
	// A run that could not be parked is returned like any other, so it is
	// redelivered and parked then.
	q.logBackgroundError(ctx, "park", "pgque park failed", result.ParkErr)

	err := q.finishBatchReservation(ctx, state, reservation.Batch, left)
	if claimErr != nil {
		err = claimErr
	}
	return step, err
}

// pgQueReturn is why a claim hands ready events back: text is stored on an event
// that ends as a dead letter, label is the metric attribute.
type pgQueReturn struct{ label, text string }

var (
	pgQueReturnInvalid      = pgQueReturn{label: "invalid", text: "invalid ready event"}
	pgQueReturnNotClaimable = pgQueReturn{label: "not_claimable", text: "not claimable"}
)

// nackReserved returns events of a reserved batch for redelivery, all in one
// statement: a batch that a concurrency limit holds back returns every event it
// has. A failure is logged and the ready-run reconciler sends the runs again.
func (q *PgQueQueue) nackReserved(ctx context.Context, batchID int64, msgIDs []int64, why pgQueReturn) {
	if len(msgIDs) == 0 {
		return
	}
	if err := q.pgque(q.db).nackMany(ctx, batchID, msgIDs, q.cfg.NackDelay, why.text); err != nil {
		q.logBackgroundError(ctx, "nack", "pgque nack failed", fmt.Errorf("%s (%d events): %w", why.text, len(msgIDs), err))
		return
	}
	if qm, err := Metrics(); err == nil {
		qm.PgQueReturnedEvents.Add(ctx, int64(len(msgIDs)), metric.WithAttributes(attribute.String("reason", why.label))) //nolint:nilaway // Metrics returns a nil error only with the instance set
	}
}

// What a parked run waits for, as a metric label: its job's limits, or its
// endpoint's gate.
const (
	parkedByLimit = "limit"
	parkedByGate  = "gate"
)

func recordParkedRuns(ctx context.Context, reason string, parked int64) {
	if parked == 0 {
		return
	}
	if qm, err := Metrics(); err == nil {
		qm.ParkedRunsTotal.Add(ctx, parked, metric.WithAttributes(attribute.String("reason", reason)))
	}
}

func messageIDs(candidates []pgQueCandidate) []int64 {
	ids := make([]int64, len(candidates))
	for i := range candidates {
		ids[i] = candidates[i].Message.ID
	}
	return ids
}
