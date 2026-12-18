package pipelines

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

const (
	// eventWakeLimit is the most waits that the events of one batch of timers wake together. The rest
	// wait for the next batch, which the same events ask for.
	eventWakeLimit = 500
	// eventCandidates is how many events one read returns for each wait.
	eventCandidates = 8
	// eventPayloadsKept bounds the payloads held while filters are evaluated.
	eventPayloadsKept = 32
)

// eventWakes are the waits that a batch of timers looks at for an event.
type eventWakes struct {
	// delivering are the events whose deliveries are in the batch.
	delivering []string
	// delivered are the waits those deliveries reached.
	delivered []string
	// looking are the waits whose own timer fired, to match an event or to time out.
	looking []string
}

// wakesOf reads the waits that the events being delivered reach. It runs before the transaction
// locks a run (store.Queries.NextWaitsOfEvents). A delivery that failed before gives each of its
// waits a timer of its own instead, so that one run that cannot move does not hold back the others.
func (d *TimerDriver) wakesOf(ctx context.Context, q *store.Queries, taken []store.Timer) (eventWakes, error) {
	var wakes eventWakes
	var apart []string
	for _, timer := range taken {
		switch timer.Kind {
		case store.TimerEventDelivery:
			if timer.Attempts > 0 {
				apart = append(apart, timer.SubjectID)
			} else {
				wakes.delivering = append(wakes.delivering, timer.SubjectID)
			}
		case store.TimerEventMatch, store.TimerEventTimeout:
			wakes.looking = append(wakes.looking, timer.SubjectID)
		default:
		}
	}
	waits, err := q.NextWaitsOfEvents(ctx, apart, eventWakeLimit)
	if err != nil {
		return eventWakes{}, err
	}
	if len(waits) > 0 {
		if err := q.ArmEventMatches(ctx, waits); err != nil {
			return eventWakes{}, err
		}
	}
	if wakes.delivered, err = q.NextWaitsOfEvents(ctx, wakes.delivering, eventWakeLimit); err != nil {
		return eventWakes{}, err
	}
	return wakes, nil
}

// timers are the waits of the deliveries as match timers, for the lock of their pipeline runs.
func (w *eventWakes) timers() []store.Timer {
	timers := make([]store.Timer, len(w.delivered))
	for i, id := range w.delivered {
		timers[i] = store.Timer{Kind: store.TimerEventMatch, SubjectID: id}
	}
	return timers
}

// matchEvents ends each wait that has an event to take, with the oldest one its run has not used,
// and queues the job runs among them again. It locks the rows of the runs first, so an event, a
// timeout and a cancel of one wait have one winner.
func (d *TimerDriver) matchEvents(ctx context.Context, q *store.Queries, wakes *eventWakes, fired *firedTimers) error {
	waits := slices.Concat(wakes.looking, wakes.delivered)
	if len(waits) == 0 {
		return nil
	}
	slices.Sort(waits)
	if err := q.LockRunsOfEventWaits(ctx, waits); err != nil {
		return err
	}
	pairing := eventPairing{
		callback: d.callback, queries: q,
		used: make(map[string]bool), payloads: make(map[string]json.RawMessage),
	}
	if err := pairing.add(ctx, wakes.looking, nil); err != nil {
		return err
	}
	delivered := slices.DeleteFunc(wakes.delivered, func(id string) bool { return slices.Contains(wakes.looking, id) })
	if err := pairing.add(ctx, delivered, append([]string{}, wakes.delivering...)); err != nil {
		return err
	}
	if len(pairing.matches) == 0 {
		return nil
	}
	var err error
	if fired.received, err = q.ReceiveEvents(ctx, pairing.matches); err != nil {
		return err
	}
	crashpoint.Hit(crashpoint.PipelineAfterEventsReceived)
	return d.queueReceived(ctx, q, fired)
}

// eventPairing picks the event that each wait of a batch takes.
type eventPairing struct {
	callback *StepCallback
	queries  *store.Queries
	matches  []store.EventMatch
	// used holds the run and event pairs already taken.
	used map[string]bool
	// payloads are those read for filters, at most eventPayloadsKept.
	payloads map[string]json.RawMessage
}

// add pairs waits with events. The longest open wait of a run goes first, and takes the oldest event
// that fits it.
func (p *eventPairing) add(ctx context.Context, waits, delivering []string) error {
	if len(waits) == 0 {
		return nil
	}
	candidates, err := p.queries.ListEventCandidates(ctx, waits, delivering, eventCandidates, nil)
	if err != nil {
		return err
	}
	for start := 0; start < len(candidates); {
		end := start + 1
		for end < len(candidates) && candidates[end].WaitID == candidates[start].WaitID {
			end++
		}
		if err := p.pair(ctx, candidates[start:end], delivering); err != nil {
			return err
		}
		start = end
	}
	return nil
}

// pair gives one wait the first event that fits it, and reads more events while it has seen none.
func (p *eventPairing) pair(ctx context.Context, wait []store.EventCandidate, delivering []string) error {
	for {
		taken, err := firstFitting(wait, func(c *store.EventCandidate) (bool, error) { return p.fits(ctx, c) })
		if err != nil {
			return err
		}
		if taken != nil {
			p.used[taken.RunID+taken.EventID] = true
			p.matches = append(p.matches, store.EventMatch{WaitID: taken.WaitID, EventID: taken.EventID})
			return nil
		}
		if len(wait) < eventCandidates {
			return nil
		}
		last := wait[len(wait)-1]
		if wait, err = p.queries.ListEventCandidates(ctx, []string{last.WaitID}, delivering, eventCandidates, &last); err != nil {
			return err
		}
	}
}

func (p *eventPairing) fits(ctx context.Context, c *store.EventCandidate) (bool, error) {
	if p.used[c.RunID+c.EventID] {
		return false, nil
	}
	if len(c.Filter) == 0 {
		return true, nil
	}
	payload, ok := p.payloads[c.EventID]
	if !ok {
		var err error
		if payload, err = p.queries.GetEventPayload(ctx, c.EventID); err != nil {
			return false, err
		}
		if len(p.payloads) >= eventPayloadsKept {
			clear(p.payloads)
		}
		p.payloads[c.EventID] = payload
	}
	return p.callback.fitsWait(c.Filter, payload), nil
}

func firstFitting(
	candidates []store.EventCandidate, fits func(*store.EventCandidate) (bool, error),
) (*store.EventCandidate, error) {
	for i := range candidates {
		ok, err := fits(&candidates[i])
		if err != nil {
			return nil, err
		}
		if ok {
			return &candidates[i], nil
		}
	}
	return nil, nil //nolint:nilnil // No candidate fits is an answer; the caller tests for nil.
}

// queueReceived moves the job runs whose wait has its event back to the queue.
func (d *TimerDriver) queueReceived(ctx context.Context, q *store.Queries, fired *firedTimers) error {
	var moves []store.RunMove
	for i := range fired.received {
		if id := fired.received[i].JobRunID; id != "" && !slices.Contains(fired.queued, id) {
			fired.queued = append(fired.queued, id)
			moves = append(moves, store.RunMove{RunID: id, From: domain.RunStateWaiting, To: domain.RunStateQueued})
		}
	}
	if len(moves) == 0 {
		return nil
	}
	results, err := q.MoveRuns(ctx, moves)
	if err != nil {
		return fmt.Errorf("queue runs whose event came: %w", err)
	}
	for i, result := range results {
		if result != nil {
			return fmt.Errorf("queue run %s whose event came: %w", moves[i].RunID, result)
		}
	}
	return nil
}

// queuedAnnouncer is a queue that sends the ready events of runs moved back to queued.
type queuedAnnouncer interface {
	AnnounceQueued(ctx context.Context, runs []*domain.JobRun) error
}

// AnnounceQueued sends the ready events of the runs in the transition.
func (b boundQueue) AnnounceQueued(ctx context.Context, runs []*domain.JobRun) error {
	announcer, ok := b.queue.(interface {
		AnnounceQueuedInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error
	})
	if !ok {
		// The sweep of queued runs without a ready event finds them.
		return nil
	}
	return announcer.AnnounceQueuedInTx(queue.DeferRouteSetup(ctx), b.tx, runs)
}

// announceQueued sends the ready events of the job runs this batch queued, in its transaction.
func (d *TimerDriver) announceQueued(ctx context.Context, q *store.Queries, callback *StepCallback, ids []string) error {
	announcer, ok := callback.runQueue().(queuedAnnouncer)
	if !ok || len(ids) == 0 {
		return nil
	}
	found, err := q.GetRunsByIDs(ctx, ids)
	if err != nil {
		return fmt.Errorf("load runs whose event came: %w", err)
	}
	runs := make([]*domain.JobRun, 0, len(ids))
	for _, id := range ids {
		if run := found[id]; run != nil {
			runs = append(runs, run)
		}
	}
	if err := announcer.AnnounceQueued(ctx, runs); err != nil {
		return fmt.Errorf("announce runs whose event came: %w", err)
	}
	return nil
}

// fitsWait reports whether an event with payload fits the filter of a wait. A filter that cannot be
// evaluated fits nothing, and the wait goes on.
func (s *StepCallback) fitsWait(filter, payload json.RawMessage) bool {
	if s.waitFilter == nil {
		return false
	}
	ok, err := s.waitFilter(filter, payload)
	if err != nil {
		s.logger.Warn("event wait: the filter cannot be evaluated", "error", err)
		return false
	}
	return ok
}

// emitEvent stores the event of a step with an event_emit_key, in the transition that counts the
// step, so the event is sent once if the step completed and never if it did not. Its output is the
// payload.
//
// It reaches only the waits of the environment the pipeline sits in. One whose jobs span
// environments, or that runs no job, sits in none, and reaches only waits in none.
func (s *StepCallback) emitEvent(ctx context.Context, wc *wfCtx, f *finishedStep) error {
	step, ok := wc.stepByRef[f.step.StepRef]
	if !ok || step.EventEmitKey == "" || f.step.Status != domain.StepCompleted {
		return nil
	}
	key := renderStringTemplate(step.EventEmitKey, wc.run.Payload)
	// A key of the server would end the wait of a run for its child: see domain.SpawnAwaitEventKeyPrefix.
	if key == "" || len(key) > maxEventKeyLen || slices.ContainsFunc([]byte(key), func(c byte) bool { return c < ' ' }) ||
		strings.HasPrefix(key, domain.SpawnAwaitEventKeyPrefix) {
		s.logger.Error("emit event: the event key is not valid",
			"pipeline_run_id", wc.run.ID, "step_ref", f.step.StepRef, "key_length", len(key))
		return nil
	}
	scope, err := projectScopeOf(wc.run.ProjectID)
	if err != nil {
		return err
	}
	environmentID, err := s.engine.waitEnvironment(ctx, wc.run)
	if err != nil {
		return fmt.Errorf("read environment of event of step %s: %w", f.step.StepRef, err)
	}
	// Who waits for the event reads its payload from the event, so a large output goes into it whole.
	payload, err := s.eventPayload(wc, f)
	if err != nil {
		return err
	}
	err = s.store.SendKeyEvent(ctx, scope, &domain.KeyEvent{
		EventKey: key,
		Payload:  payload,
		Reach:    domain.EventReach{EnvironmentID: environmentID, Jobs: true, Pipelines: true},
		SentBy:   "pipeline-step:" + f.step.ID,
	})
	if err != nil {
		return fmt.Errorf("emit event of step %s: %w", f.step.StepRef, err)
	}
	return nil
}

// eventPayload is the output of the step that ended, for the event it emits.
func (s *StepCallback) eventPayload(wc *wfCtx, f *finishedStep) (json.RawMessage, error) {
	payload, ok, err := s.values.output(wc.run.ProjectID, f.step.ID, f.step.Output, f.step.OutputRef)
	if err != nil {
		return nil, fmt.Errorf("read output of step %s for its event: %w", f.step.StepRef, err)
	}
	if !ok {
		return nil, errValuesWanted
	}
	return payload, nil
}

// environmentOfJobs is the environment a pipeline sits in, given the
// environments of its jobs ("" for a job in none).
func environmentOfJobs(ids []string) string {
	if len(ids) == 1 {
		return ids[0]
	}
	return ""
}

// waitEnvironment is the environment a wait of wfRun is recorded in.
func (e *PipelineEngine) waitEnvironment(ctx context.Context, wfRun *domain.PipelineRun) (string, error) {
	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		return "", err
	}
	ids, err := e.store.ListPipelineEnvironmentIDs(ctx, scope, wfRun.PipelineID, wfRun.PipelineVersion)
	if err != nil {
		return "", fmt.Errorf("list environments of pipeline %s: %w", wfRun.PipelineID, err)
	}
	return environmentOfJobs(ids), nil
}
