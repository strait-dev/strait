package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
)

var errPgQueNoMessages = errors.New("pgque: no messages available")

type pgQueActiveBatch struct {
	BatchID  int64
	Messages []pgQueMessage
	InFlight int
	Closing  bool
}

type pgQueBatchReservation struct {
	Batch      *pgQueActiveBatch
	Candidates []pgQueCandidate
	// Invalid are the ids of the events whose payload names no run.
	Invalid []int64
}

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

func (q *PgQueQueue) DequeueNForWorkerQueues(ctx context.Context, n int, queues []domain.WorkerQueueRef) ([]domain.JobRun, error) {
	refs := normalizePgQueWorkerQueueRefs(queues)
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
		return q.dequeueFromRoute(ctx, remaining, routeKey, filter)
	})
}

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

	// claimed is not sized by n: a run is several hundred bytes and most scans
	// of an idle route claim nothing.
	emptyAttempts := 0
	for batchScan := 0; batchScan < pgQueMaxDequeueFillBatches && len(claimed) < n && emptyAttempts < pgQueMaxAttempts; batchScan++ {
		reservation, err := q.reserveFromActiveBatch(ctx, state, queueName)
		if err != nil {
			return q.endClaimOnError(ctx, claimed, pgQueFillStopped, err)
		}
		if reservation.Batch == nil {
			return claimed, nil
		}

		q.nackReserved(ctx, reservation.Batch.BatchID, reservation.Invalid, pgQueReturnInvalid)
		step, err := q.claimReservation(ctx, state, queueName, reservation, n-len(claimed), filter)
		claimed = append(claimed, step.claimed...)
		if err != nil {
			return q.endClaimOnError(ctx, claimed, step.failure, err)
		}
		if step.last {
			return claimed, nil
		}
		if len(step.claimed) == 0 {
			emptyAttempts++
			continue
		}
		emptyAttempts = 0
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

// pgQueFillStep is what one reserved batch added to a claim.
type pgQueFillStep struct {
	claimed []domain.JobRun
	// last ends the claim: the batch kept events back, or no earlier one waits behind it.
	last bool
	// failure is logged when the step ends with an error after a partial claim.
	failure string
}

// claimReservation claims up to n runs of a reserved batch and finishes the reservation.
func (q *PgQueQueue) claimReservation(
	ctx context.Context, state *pgQueRouteState, queueName string,
	reservation pgQueBatchReservation, n int, filter pgQueClaimFilter,
) (pgQueFillStep, error) {
	if len(reservation.Candidates) == 0 {
		err := q.finishBatchReservation(ctx, state, reservation.Batch, nil)
		return pgQueFillStep{failure: "pgque empty batch finish failed after partial claim"}, err
	}

	result, claimErr := q.claimBatch(ctx, queueName, reservation.Candidates, n, filter)
	returned := result.Waiting
	switch {
	case claimErr != nil:
		returned = reservation.Candidates
	case len(result.Claimed) == 0:
		// Nothing in the batch can run now: delay its queued runs so the
		// batch can be acked and later events read.
		q.nackReserved(ctx, reservation.Batch.BatchID, messageIDs(result.Waiting), pgQueReturnNotClaimable)
		returned = nil
	}
	for i := range result.Claimed {
		q.runWriter.recordClaimMetrics(ctx, &result.Claimed[i])
	}
	step := pgQueFillStep{claimed: result.Claimed, failure: pgQueFillStopped}
	recordParkedRuns(ctx, parkedByLimit, result.Parked)
	// A run that could not be parked is returned like any other, so it is
	// redelivered and parked then.
	q.logBackgroundError(ctx, "park", "pgque park failed", result.ParkErr)

	err := q.finishBatchReservation(ctx, state, reservation.Batch, returned)
	if claimErr != nil {
		err = claimErr
	}
	// A batch smaller than the receive window was not cut short by the window, so the next
	// one holds only events that arrived after its tick, and each of those woke the executor
	// on its own. Looking for it now would hold back the runs already claimed.
	step.last = len(result.Claimed) > 0 &&
		(len(returned) > 0 || len(reservation.Candidates)+len(reservation.Invalid) < q.cfg.ReceiveWindow)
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

// reserveFromActiveBatch hands the caller every event left in the route's batch,
// so one claim statement covers the whole batch. Events the claim leaves behind
// come back through finishBatchReservation.
func (q *PgQueQueue) reserveFromActiveBatch(ctx context.Context, state *pgQueRouteState, queueName string) (pgQueBatchReservation, error) {
	state.mu.Lock()
	defer state.mu.Unlock()

	if state.activeBatch != nil && state.activeBatch.Closing {
		return pgQueBatchReservation{}, nil
	}
	if state.activeBatch != nil && len(state.activeBatch.Messages) == 0 && state.activeBatch.InFlight == 0 {
		return pgQueBatchReservation{Batch: state.activeBatch}, nil
	}
	if state.activeBatch == nil {
		_, err := q.receiveBatchLocked(ctx, state, queueName, true)
		if errors.Is(err, errPgQueNoMessages) {
			return pgQueBatchReservation{}, nil
		}
		if err != nil {
			return pgQueBatchReservation{}, err
		}
	}
	batch := state.activeBatch
	if len(batch.Messages) == 0 {
		return pgQueBatchReservation{}, nil
	}

	candidates, invalid := splitReadyMessages(batch.Messages)
	batch.Messages = nil
	if len(candidates) > 0 {
		batch.InFlight++
	}
	return pgQueBatchReservation{Batch: batch, Candidates: candidates, Invalid: invalid}, nil
}

// splitReadyMessages decodes the messages of a batch and names those that are no ready event.
func splitReadyMessages(messages []pgQueMessage) (candidates []pgQueCandidate, invalid []int64) {
	candidates = make([]pgQueCandidate, 0, len(messages))
	for _, msg := range messages {
		event, err := decodePgQueReadyEvent(msg.Payload)
		if err != nil || event.RunID == "" {
			invalid = append(invalid, msg.ID)
			continue
		}
		candidates = append(candidates, pgQueCandidate{Message: msg, Event: event})
	}
	return candidates, invalid
}

func (q *PgQueQueue) finishBatchReservation(ctx context.Context, state *pgQueRouteState, batch *pgQueActiveBatch, returnCandidates []pgQueCandidate) error {
	if batch == nil {
		return nil
	}
	if !q.closeBatchIfDrained(state, batch, returnCandidates) {
		return nil
	}
	if err := q.pgque(q.db).ack(ctx, batch.BatchID); err != nil {
		q.reopenBatchAfterAckFailure(state, batch)
		return err
	}
	q.clearAckedBatch(state, batch)
	return nil
}

func (q *PgQueQueue) closeBatchIfDrained(state *pgQueRouteState, batch *pgQueActiveBatch, returnCandidates []pgQueCandidate) bool {
	state.mu.Lock()
	defer state.mu.Unlock()

	if state.activeBatch == batch && !batch.Closing {
		for _, candidate := range returnCandidates {
			batch.Messages = append(batch.Messages, candidate.Message)
		}
		if batch.InFlight > 0 {
			batch.InFlight--
		}
		if len(batch.Messages) == 0 && batch.InFlight == 0 {
			batch.Closing = true
		}
	}
	return state.activeBatch == batch && batch.Closing
}

func (q *PgQueQueue) reopenBatchAfterAckFailure(state *pgQueRouteState, batch *pgQueActiveBatch) {
	state.mu.Lock()
	defer state.mu.Unlock()

	if state.activeBatch == batch {
		batch.Closing = false
	}
}

func (q *PgQueQueue) clearAckedBatch(state *pgQueRouteState, batch *pgQueActiveBatch) {
	state.mu.Lock()
	defer state.mu.Unlock()

	if state.activeBatch == batch {
		state.activeBatch = nil
	}
}

// pgQueLagProbeInterval is the least time between two reads of the consumer lag that follow a
// batch with events.
const pgQueLagProbeInterval = time.Second

// activeBatchLocked requires state.mu to be held by the caller. PgQue batches
// are acked as a unit, so local reservations must mutate state.activeBatch
// synchronously with receive/ack bookkeeping.
func (q *PgQueQueue) activeBatchLocked(ctx context.Context, state *pgQueRouteState, queueName string) (*pgQueActiveBatch, error) {
	return q.receiveBatchLocked(ctx, state, queueName, false)
}

// receiveBatchLocked is activeBatchLocked, and forceTick makes the first receive follow a forced
// tick of its own. The receive and the lag read travel as one transaction when the handle can send
// a batch.
func (q *PgQueQueue) receiveBatchLocked(ctx context.Context, state *pgQueRouteState, queueName string, forceTick bool) (*pgQueActiveBatch, error) {
	if batch := state.activeBatch; batch != nil && (len(batch.Messages) > 0 || batch.InFlight > 0 || batch.Closing) {
		return batch, nil
	}
	client := q.pgque(q.db)
	for attempt := range pgQueMaxCatchUpBatches {
		messages, lag, haveLag, err := q.receiveOnce(ctx, state, queueName, client, forceTick && attempt == 0)
		if err != nil {
			return nil, err
		}
		if len(messages) > 0 {
			q.probeConsumerLag(ctx, state, queueName, client, lag, haveLag)
			batch := &pgQueActiveBatch{BatchID: messages[0].BatchID, Messages: messages}
			state.activeBatch = batch
			return batch, nil
		}

		caughtUp, err := consumerCaughtUp(ctx, client, queueName, lag, haveLag)
		if err != nil {
			return nil, err
		}
		if caughtUp {
			return nil, errPgQueNoMessages
		}
	}
	return nil, errPgQueNoMessages
}

// consumerCaughtUp reports, after an empty receive, whether no batch waits behind it. It
// reads the lag unless the receive returned it.
func consumerCaughtUp(ctx context.Context, client pgQueClient, queueName string, lag int64, haveLag bool) (bool, error) {
	if !haveLag {
		var err error
		if lag, err = client.consumerLag(ctx, queueName); err != nil {
			return false, err
		}
	}
	recordPgQueConsumerLag(ctx, lag)
	return lag == 0, nil
}

// probeConsumerLag feeds the lag gauge for a batch with events. That lag only feeds the
// gauge, so it is read once per interval and not once per batch: at light load the read
// was a round trip per claim.
func (q *PgQueQueue) probeConsumerLag(
	ctx context.Context, state *pgQueRouteState, queueName string, client pgQueClient, lag int64, haveLag bool,
) {
	if time.Since(state.lastLagProbe) < pgQueLagProbeInterval {
		return
	}
	state.lastLagProbe = time.Now()
	if !haveLag {
		var err error
		if lag, err = client.consumerLag(ctx, queueName); err != nil {
			q.logBackgroundError(ctx, "consumer_lag", "pgque consumer lag probe failed", err)
			return
		}
	}
	recordPgQueConsumerLag(ctx, lag)
}

// receiveOnce reads the next batch of the consumer, after a forced tick when forceTick is set. The
// tick is its own transaction, committed before the receive starts. The lag it returns is valid
// when haveLag is true; a handle that cannot batch leaves the lag read to the caller.
func (q *PgQueQueue) receiveOnce(ctx context.Context, state *pgQueRouteState, queueName string, client pgQueClient, forceTick bool) (messages []pgQueMessage, lag int64, haveLag bool, err error) {
	if forceTick {
		q.maybeForceTick(ctx, state, queueName)
	}
	messages, lag, ran, err := client.receiveWithLag(ctx, queueName, pgQueReceiveAll)
	if !ran {
		messages, err = client.receive(ctx, queueName, pgQueReceiveAll)
		return messages, 0, false, err
	}
	return messages, lag, err == nil, err
}
