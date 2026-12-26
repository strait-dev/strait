package queue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/samber/lo"
)

var errPgQueNoMessages = errors.New("pgque: no messages available")

// pgQueBatchOrderAge is how long the order a batch is claimed in stands before the
// priorities are read again: a large batch can stay active for minutes, and the
// priority promoter raises the runs that wait in it.
const pgQueBatchOrderAge = 5 * time.Second

// pgQueSliceWait is the longest a claim waits for the claims that hold the last events of
// a batch. Those take milliseconds; the bound is for one that is stuck.
const pgQueSliceWait = 100 * time.Millisecond

// pgQueActiveBatch is the PgQue batch a route is being claimed from. PgQue acks a
// batch as a unit, so each claim takes a slice of its events and the batch is acked
// when no event is left and no slice is out. pgQueRouteState.mu guards it.
type pgQueActiveBatch struct {
	BatchID int64
	// Ready are the events no claim holds, in claim order once orderedAt is set.
	Ready []pgQueCandidate
	// Passed are events a claim could not use while it claimed others beside them. They
	// are handed out again only when Ready has nothing for a claim, so they never hold
	// back the events behind them.
	Passed []pgQueCandidate
	// Early are runs found ahead of their events, in claim order. They are handed out beside
	// Ready and dropped with the batch.
	Early []pgQueCandidate
	// turn is the turn the claims have come to.
	turn int32
	// Invalid are the ids of the events whose payload names no run.
	Invalid []int64
	// InFlight counts the slices that claims hold.
	InFlight int
	Closing  bool
	// orderedAt is when the claim order was read. It is zero while an event of Ready has no
	// place in the order.
	orderedAt time.Time
	// ordering says a claim is reading the order.
	ordering bool
	// changed, when a claim waits on it, is closed at the next return of a slice, when the
	// order is in, and at the end of the ack.
	changed chan struct{}
}

// pgQueSliceRequest is what one claim asks of a route's batch.
type pgQueSliceRequest struct {
	// Size is the most events to hand out.
	Size int
	// ProjectID, when set, is the only project the claim takes runs of.
	ProjectID string
	// Partitions are the projects this process makes claims for.
	Partitions []string
	// Holding says the caller has claimed runs already. It takes only events that are
	// visible now: waiting for another claim to finish or for a tick would delay those runs.
	Holding bool
	// Since is when the claim began.
	Since time.Time
}

// mayTake reports whether the claim can use an event. One whose project is not known yet
// counts as its own, and the claim statement decides.
func (r *pgQueSliceRequest) mayTake(c *pgQueCandidate) bool {
	return r.ProjectID == "" || c.projectID == "" || strings.EqualFold(c.projectID, r.ProjectID)
}

// leaves reports whether an event is for the claim of another partition of this process.
func (r *pgQueSliceRequest) leaves(c *pgQueCandidate) bool {
	return !r.mayTake(c) && slices.ContainsFunc(r.Partitions, func(project string) bool {
		return strings.EqualFold(project, c.projectID)
	})
}

type pgQueBatchReservation struct {
	Batch      *pgQueActiveBatch
	Candidates []pgQueCandidate
	// Invalid are the ids of the events whose payload names no run.
	Invalid []int64
	// More says the batch still had events that no claim holds.
	More bool
}

// newPgQueActiveBatch decodes the messages of a received batch.
func newPgQueActiveBatch(batchID int64, messages []pgQueMessage) *pgQueActiveBatch {
	ready, invalid := splitReadyMessages(messages)
	return &pgQueActiveBatch{BatchID: batchID, Ready: ready, Invalid: invalid}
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

// wait returns a channel that the next signal closes.
func (b *pgQueActiveBatch) wait() <-chan struct{} {
	if b.changed == nil {
		b.changed = make(chan struct{})
	}
	return b.changed
}

func (b *pgQueActiveBatch) signal() {
	if b.changed != nil {
		close(b.changed)
		b.changed = nil
	}
}

func (b *pgQueActiveBatch) empty() bool {
	return len(b.Ready) == 0 && len(b.Passed) == 0 && len(b.Invalid) == 0
}

// hasReadyFor reports whether a claim would find an event it can use in Ready.
func (b *pgQueActiveBatch) hasReadyFor(request *pgQueSliceRequest) bool {
	return slices.ContainsFunc(b.Ready, func(c pgQueCandidate) bool { return request.mayTake(&c) })
}

// hasSliceFor reports whether the claim has anything to do with what the batch holds. A batch
// with no event left needs a claim to finish it. A claim that has runs does not look at
// Passed, and none looks at events that are all for other partitions.
func (b *pgQueActiveBatch) hasSliceFor(request *pgQueSliceRequest) bool {
	switch {
	case len(b.Ready)+len(b.Passed) == 0 || b.hasReadyFor(request):
		return true
	case request.Holding:
		return false
	default:
		mine := func(c pgQueCandidate) bool { return !request.leaves(&c) }
		return len(b.Invalid) > 0 || slices.ContainsFunc(b.Ready, mine) || slices.ContainsFunc(b.Passed, mine)
	}
}

// take removes the next slice from the batch: the first events the claim can use, or
// everything no other partition claims when it can use none of Ready. The claim then returns
// what it cannot use, so the batch can be acked and later events read.
func (b *pgQueActiveBatch) take(request *pgQueSliceRequest) []pgQueCandidate {
	if !b.hasReadyFor(request) {
		left, taken := lo.FilterReject(slices.Concat(b.Ready, b.Passed), func(c pgQueCandidate, _ int) bool {
			return request.leaves(&c)
		})
		b.Ready, b.Passed = left, nil
		return taken
	}
	if request.ProjectID == "" {
		return b.takeFirst(request.Size)
	}
	taken := make([]pgQueCandidate, 0, min(request.Size, len(b.Ready)))
	rest := make([]pgQueCandidate, 0, len(b.Ready))
	for i, candidate := range b.Ready {
		if len(taken) == request.Size {
			rest = append(rest, b.Ready[i:]...)
			break
		}
		if request.mayTake(&candidate) {
			taken = append(taken, candidate)
			continue
		}
		rest = append(rest, candidate)
	}
	b.Ready = rest
	return taken
}

// putBack returns events at their place in the claim order.
func (b *pgQueActiveBatch) putBack(candidates []pgQueCandidate) {
	early, events := lo.FilterReject(candidates, func(c pgQueCandidate, _ int) bool { return c.early })
	if len(early) > 0 {
		b.Early = append(early, b.Early...)
		slices.SortStableFunc(b.Early, compareClaimOrder)
	}
	if len(events) > 0 {
		b.Ready = slices.Concat(events, b.Ready)
		b.sortReady()
	}
}

// sortReady restores the claim order, or records that it must be read again because an
// event came back without a place in it.
func (b *pgQueActiveBatch) sortReady() {
	if slices.ContainsFunc(b.Ready, func(c pgQueCandidate) bool { return !c.ordered() }) {
		b.orderedAt = time.Time{}
	}
	if !b.orderedAt.IsZero() {
		slices.SortStableFunc(b.Ready, compareClaimOrder)
	}
}

// applyOrder gives the events of Ready the order read for them, and drops those whose run is
// no longer queued. Events that came back while the order was read keep what they had.
func (b *pgQueActiveBatch) applyOrder(order pgQueBatchOrder) {
	kept := b.Ready[:0]
	for _, candidate := range b.Ready {
		if i, asked := order.positions[candidate.Message.ID]; asked {
			candidate = order.events[i]
			if !candidate.ordered() {
				continue
			}
		}
		kept = append(kept, candidate)
	}
	clear(b.Ready[len(kept):])
	b.Ready = kept
	b.orderedAt = time.Now()
	if slices.ContainsFunc(b.Ready, func(c pgQueCandidate) bool { return !c.ordered() }) {
		b.orderedAt = time.Time{}
		return
	}
	takeTurns(b.Ready, b.turn)
}

// compareClaimOrder is the order the events of a batch are handed out in: turn by turn, and
// within a turn as compareRunOrder has it.
func compareClaimOrder(a, b pgQueCandidate) int {
	return cmp.Or(cmp.Compare(a.turn, b.turn), compareRunOrder(a, b))
}

// compareRunOrder is the order of the claim statement: highest priority first, then oldest
// first.
func compareRunOrder(a, b pgQueCandidate) int {
	return cmp.Or(
		cmp.Compare(b.priority, a.priority),
		cmp.Compare(a.createdAt, b.createdAt),
		strings.Compare(a.Event.RunID, b.Event.RunID),
	)
}

// reserveFromActiveBatch hands the caller the next slice of the route's batch, and
// receives a batch first when there is none. Several callers hold slices of one batch at
// once, and no event is in two of them. Each slice goes back through
// finishBatchReservation. A reservation with no Batch means there is nothing to claim.
//
// When other callers hold the last events of the batch, it waits for them: PgQue gives a
// consumer its next batch only after the ack, and the event the caller was woken for may
// be in that one.
func (q *PgQueQueue) reserveFromActiveBatch(
	ctx context.Context, state *pgQueRouteState, queueName string, request pgQueSliceRequest,
) (pgQueBatchReservation, error) {
	var deadline time.Time
	for {
		reservation, next := takeSlice(state, request)
		var err error
		switch next.action {
		case pgQueSliceDone:
			return reservation, nil
		case pgQueSliceReceive:
			err = q.receiveBatch(ctx, state, queueName, request)
		case pgQueSliceOrder:
			err = q.orderBatch(ctx, state, next.batch, next.events)
		case pgQueSliceAwaitOrder:
			err = awaitBatchChange(ctx, next.changed, time.Time{})
		case pgQueSliceLook:
			q.lookAhead(ctx, state, next.batch, next.projects)
		case pgQueSliceAwaitSlices:
			if deadline.IsZero() {
				deadline = time.Now().Add(pgQueSliceWait)
			}
			err = awaitBatchChange(ctx, next.changed, deadline)
		}
		if errors.Is(err, errPgQueNoMessages) {
			return pgQueBatchReservation{}, nil
		}
		if err != nil {
			return pgQueBatchReservation{}, err
		}
	}
}

// awaitBatchChange waits for a batch to change. At the deadline, when there is one, there is
// nothing to claim.
func awaitBatchChange(ctx context.Context, changed <-chan struct{}, deadline time.Time) error {
	var expired <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		expired = timer.C
	}
	select {
	case <-changed:
		return nil
	case <-expired:
		return errPgQueNoMessages
	case <-ctx.Done():
		return fmt.Errorf("pgque claim: %w", ctx.Err())
	}
}

// pgQueSliceAction is what a caller does after it asked for a slice, with no lock held.
type pgQueSliceAction int

const (
	// pgQueSliceDone is to use the answer.
	pgQueSliceDone pgQueSliceAction = iota
	// pgQueSliceReceive is to receive a batch.
	pgQueSliceReceive
	// pgQueSliceOrder is to read the claim order of the batch.
	pgQueSliceOrder
	// pgQueSliceAwaitOrder is to wait for the claim that reads the order.
	pgQueSliceAwaitOrder
	// pgQueSliceAwaitSlices is to wait for the claims that hold the last events.
	pgQueSliceAwaitSlices
	// pgQueSliceLook is to look ahead for runs of projects the batch has none of.
	pgQueSliceLook
)

type pgQueSliceStep struct {
	action pgQueSliceAction
	// changed is what the two waits wait for.
	changed <-chan struct{}
	// batch and events are what to order.
	batch  *pgQueActiveBatch
	events []pgQueCandidate
	// projects are the ones a look ahead leaves out.
	projects []string
}

// takeSlice reserves a slice of the active batch. It only moves events between slices in
// memory: whatever takes a database call or a wait is left to the caller, after state.mu.
func takeSlice(state *pgQueRouteState, request pgQueSliceRequest) (pgQueBatchReservation, pgQueSliceStep) {
	state.mu.Lock()
	defer state.mu.Unlock()

	batch := state.activeBatch
	if batch == nil {
		return pgQueBatchReservation{}, pgQueSliceStep{action: pgQueSliceReceive}
	}
	if batch.Closing || (batch.empty() && batch.InFlight > 0) {
		if request.Holding {
			return pgQueBatchReservation{}, pgQueSliceStep{}
		}
		return pgQueBatchReservation{}, pgQueSliceStep{action: pgQueSliceAwaitSlices, changed: batch.wait()}
	}
	if step := batch.orderStep(request.Size); step.action != pgQueSliceDone {
		return pgQueBatchReservation{}, step
	}
	if !batch.hasSliceFor(&request) {
		return pgQueBatchReservation{}, pgQueSliceStep{}
	}
	if state.lookIsDue(&request) {
		state.looking = true
		return pgQueBatchReservation{}, pgQueSliceStep{action: pgQueSliceLook, batch: batch, projects: batch.projectsInReach()}
	}
	reservation := pgQueBatchReservation{Batch: batch, Candidates: batch.take(&request), Invalid: batch.Invalid}
	reservation.More = len(batch.Ready) > 0
	batch.Invalid = nil
	batch.InFlight++
	return reservation, pgQueSliceStep{}
}

// orderStep says what a claim of size events has to do before it takes them in claim order.
// Only a batch with more events than the claim asked for needs its order: the claim statement
// orders what it is given. The order of a batch is read by one claim at a time, and one that is
// being read again stands until the new one is in.
func (b *pgQueActiveBatch) orderStep(size int) pgQueSliceStep {
	switch {
	case len(b.Ready) <= size || time.Since(b.orderedAt) < pgQueBatchOrderAge:
		return pgQueSliceStep{}
	case !b.ordering:
		b.ordering = true
		return pgQueSliceStep{action: pgQueSliceOrder, batch: b, events: slices.Clone(b.Ready)}
	case b.orderedAt.IsZero():
		return pgQueSliceStep{action: pgQueSliceAwaitOrder, changed: b.wait()}
	default:
		return pgQueSliceStep{}
	}
}

// pgQueBatchOrder is the claim order read for the events of a batch. An event whose run is
// no longer queued has no place in it.
type pgQueBatchOrder struct {
	events []pgQueCandidate
	// positions are the places in events, by message id.
	positions map[int64]int
}

// orderBatch reads the claim order of the batch's events by the runs' current priorities and
// puts it in place. The caller was told to by takeSlice, and no other claim does it
// meanwhile. The query runs without state.mu.
func (q *PgQueQueue) orderBatch(
	ctx context.Context, state *pgQueRouteState, batch *pgQueActiveBatch, events []pgQueCandidate,
) error {
	order, err := q.readBatchOrder(ctx, events)

	state.mu.Lock()
	defer state.mu.Unlock()
	batch.ordering = false
	if err == nil {
		batch.applyOrder(order)
	}
	batch.signal()
	return err
}

// readBatchOrder reads the current priority, age and project of the runs of events, which it
// owns.
func (q *PgQueQueue) readBatchOrder(ctx context.Context, events []pgQueCandidate) (pgQueBatchOrder, error) {
	order := pgQueBatchOrder{events: events, positions: make(map[int64]int, len(events))}
	runIDs := make([]string, len(events))
	for i := range events {
		events[i].createdAt = 0
		order.positions[events[i].Message.ID] = i
		runIDs[i] = events[i].Event.RunID
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	rows, err := q.db.Query(ctx, `
		SELECT input.ord, r.priority, r.created_at, r.project_id::text
		FROM unnest($1::uuid[]) WITH ORDINALITY AS input(id, ord)
		JOIN runs r ON r.id = input.id AND (r.state = 'queued') IS TRUE`, runIDs)
	if err != nil {
		return pgQueBatchOrder{}, fmt.Errorf("pgque batch order: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			position  int64
			priority  int
			createdAt time.Time
			projectID string
		)
		if err := rows.Scan(&position, &priority, &createdAt, &projectID); err != nil {
			return pgQueBatchOrder{}, fmt.Errorf("pgque batch order scan: %w", err)
		}
		event := &events[position-1]
		event.priority, event.createdAt, event.projectID = priority, createdAt.UnixMicro(), projectID
	}
	if err := rows.Err(); err != nil {
		return pgQueBatchOrder{}, fmt.Errorf("pgque batch order rows: %w", err)
	}
	return order, nil
}

// pgQueLeftovers are the events a claim gives back to its batch.
type pgQueLeftovers struct {
	// Ready are events another claim can use now.
	Ready []pgQueCandidate
	// Passed are events this claim could not use.
	Passed []pgQueCandidate
}

// finishBatchReservation ends one slice and acks the batch when it was the last. The
// claim of every slice has committed by then, whatever order they finish in.
func (q *PgQueQueue) finishBatchReservation(ctx context.Context, state *pgQueRouteState, batch *pgQueActiveBatch, left pgQueLeftovers) error {
	if batch == nil {
		return nil
	}
	if !q.closeBatchIfDrained(state, batch, left) {
		return nil
	}
	if err := q.pgque(q.db).ack(ctx, batch.BatchID); err != nil {
		q.reopenBatchAfterAckFailure(state, batch)
		return err
	}
	q.clearAckedBatch(state, batch)
	return nil
}

func (q *PgQueQueue) closeBatchIfDrained(state *pgQueRouteState, batch *pgQueActiveBatch, left pgQueLeftovers) bool {
	state.mu.Lock()
	defer state.mu.Unlock()

	if state.activeBatch == batch && !batch.Closing {
		batch.putBack(left.Ready)
		batch.Passed = append(batch.Passed, left.Passed...)
		if batch.InFlight > 0 {
			batch.InFlight--
		}
		batch.Closing = batch.empty() && batch.InFlight == 0
		batch.signal()
	}
	return state.activeBatch == batch && batch.Closing
}

func (q *PgQueQueue) reopenBatchAfterAckFailure(state *pgQueRouteState, batch *pgQueActiveBatch) {
	state.mu.Lock()
	defer state.mu.Unlock()

	if state.activeBatch == batch {
		batch.Closing = false
		batch.signal()
	}
}

func (q *PgQueQueue) clearAckedBatch(state *pgQueRouteState, batch *pgQueActiveBatch) {
	state.mu.Lock()
	defer state.mu.Unlock()

	if state.activeBatch == batch {
		state.activeBatch = nil
		batch.signal()
	}
}

// receiveBatch makes the next batch of the route its active batch, or returns
// errPgQueNoMessages. state.receiving lets one caller receive at a time, and state.mu is
// free while it waits and reads.
//
// The caller was woken for an event committed before its claim began, and no other wake
// will come for it. So it is told there is nothing only after reading a tick begun since
// then. One already made that late, for another caller, serves as well as a new one, and
// ticks still unread are read before one is forced.
func (q *PgQueQueue) receiveBatch(ctx context.Context, state *pgQueRouteState, queueName string, request pgQueSliceRequest) error {
	select {
	case state.receiving <- struct{}{}:
		defer func() { <-state.receiving }()
	case <-ctx.Done():
		return fmt.Errorf("pgque receive: %w", ctx.Err())
	}

	state.mu.Lock()
	active := state.activeBatch != nil
	state.mu.Unlock()
	if active {
		return nil
	}

	err := errPgQueNoMessages
	var batch *pgQueActiveBatch
	if state.unreadTicks {
		batch, err = q.receiveNextBatch(ctx, state, queueName)
	}
	if errors.Is(err, errPgQueNoMessages) && !request.Holding && !state.tickBegan.After(request.Since) {
		q.maybeForceTick(ctx, state, queueName)
		batch, err = q.receiveNextBatch(ctx, state, queueName)
	}
	if err != nil {
		q.noteUnseen(state, &request, err)
		return err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	state.activeBatch = batch
	if first := time.Now().Add(pgQueLookGap); state.nextLook.Before(first) {
		state.nextLook = first
	}
	return nil
}

// noteUnseen records a claim that ends with the runs it has, after an empty receive that no tick begun since
// it was woken came before. The caller holds state.receiving.
func (q *PgQueQueue) noteUnseen(state *pgQueRouteState, request *pgQueSliceRequest, err error) {
	if request.Holding && errors.Is(err, errPgQueNoMessages) && !state.tickBegan.After(request.Since) {
		q.unseen.Store(true)
	}
}

// pgQueLagProbeInterval is the least time between two reads of the consumer lag that follow a
// batch with events.
const pgQueLagProbeInterval = time.Second

// receiveNextBatch reads the next batch with events, or returns errPgQueNoMessages. The
// receive and the lag read travel as one transaction when the handle can send a batch. The
// caller holds state.receiving.
func (q *PgQueQueue) receiveNextBatch(ctx context.Context, state *pgQueRouteState, queueName string) (*pgQueActiveBatch, error) {
	client := q.pgque(q.db)
	// Until the lag says otherwise.
	state.unreadTicks = true
	for range pgQueMaxCatchUpBatches {
		messages, lag, haveLag, err := q.receiveOnce(ctx, queueName, client)
		if err != nil {
			return nil, err
		}
		if len(messages) > 0 {
			// The cursor moves past this batch's own tick when the batch is acked.
			state.unreadTicks = !haveLag || lag > 1
			q.probeConsumerLag(ctx, state, queueName, client, lag, haveLag)
			return newPgQueActiveBatch(messages[0].BatchID, messages), nil
		}

		caughtUp, err := consumerCaughtUp(ctx, client, queueName, lag, haveLag)
		if err != nil {
			return nil, err
		}
		if caughtUp {
			state.unreadTicks = false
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

// probeConsumerLag feeds the lag gauge for a batch with events. A handle that cannot return
// the lag with the receive reads it for the gauge alone, so it is read once per interval and
// not once per batch: at light load the read was a round trip per claim.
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

// receiveOnce reads the next batch of the consumer. The tick that precedes it is its own
// transaction, committed before the receive starts. The lag it returns is valid when haveLag
// is true; a handle that cannot batch leaves the lag read to the caller.
func (q *PgQueQueue) receiveOnce(ctx context.Context, queueName string, client pgQueClient) (messages []pgQueMessage, lag int64, haveLag bool, err error) {
	messages, lag, ran, err := client.receiveWithLag(ctx, queueName, pgQueReceiveAll)
	if !ran {
		messages, err = client.receive(ctx, queueName, pgQueReceiveAll)
		return messages, 0, false, err
	}
	return messages, lag, err == nil, err
}
