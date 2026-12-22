package events

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/samber/lo"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/store"
)

// A sink that cannot take its rows does not hold back the others: the event is
// published, and what the sink missed is noted in event_sink_owed in the same
// transaction. The relay writes it later. specs/sinkowed models the rule.

const (
	// sinkProbes is how many events fail, with none written before them, until the
	// relay takes the sink to be down and stops trying the rest.
	sinkProbes = 5
	// sinkMaxBackoff caps the wait before a sink that is down is tried again, which
	// is how late its rows are once it works.
	sinkMaxBackoff = 30 * time.Second
	// sinkRefusedBackoff is the cap when the sink refused at once instead of running
	// into a time limit. Such a try is cheap, and one event that is at fault, alone
	// in a quiet sink, looks the same: the events after it wait this long at most.
	sinkRefusedBackoff = 5 * time.Second
	// owedCheckInterval spaces the looks at what sinks are owed while one is owed
	// something, and owedIdleCheckInterval while none is. The leader knows of what it
	// noted itself, so the second only finds what somebody else left.
	owedCheckInterval     = time.Second
	owedIdleCheckInterval = time.Minute
	// owedAlertAfter is how long a sink may be owed an event before it is logged as
	// an error.
	owedAlertAfter = 5 * time.Minute
)

// rowSink is a sink whose rows are in PostgreSQL.
type rowSink struct {
	name string
	// wants reports whether the event has rows for the sink.
	wants func(e *batchEvent) bool
	// write writes the rows of the events with one statement, or for the Record one
	// for each chain.
	write func(ctx context.Context, tx Store, events []*batchEvent) error
}

// rowSinks are in the order a pass writes them. The Record is last: an append
// locks the head of each chain it adds to until the transaction ends.
var rowSinks = [...]rowSink{
	{name: sinkWebhook, wants: func(e *batchEvent) bool { return len(e.webhooks) > 0 }, write: writeWebhooks},
	{name: sinkNotification, wants: func(e *batchEvent) bool { return len(e.notifications) > 0 }, write: writeNotifications},
	{name: sinkJobStats, wants: func(e *batchEvent) bool { return e.sample != nil }, write: writeJobStats},
	{name: sinkLogDrain, wants: func(e *batchEvent) bool { return e.drainRun != nil }, write: writeDrainRuns},
	{name: sinkAudit, wants: func(e *batchEvent) bool { return e.entry != nil }, write: writeEntries},
}

// The places in rowSinks that the code names.
const (
	jobStatsSink = 2
	recordSink   = len(rowSinks) - 1
)

func writeWebhooks(ctx context.Context, tx Store, events []*batchEvent) error {
	return tx.CreateOutboxWebhookDeliveries(ctx, relayScope,
		lo.FlatMap(events, func(e *batchEvent, _ int) []store.OutboxWebhookDelivery { return e.webhooks }))
}

func writeNotifications(ctx context.Context, tx Store, events []*batchEvent) error {
	return tx.CreateOutboxNotificationDeliveries(ctx, relayScope,
		lo.FlatMap(events, func(e *batchEvent, _ int) []domain.NotificationDelivery { return e.notifications }))
}

func writeJobStats(ctx context.Context, tx Store, events []*batchEvent) error {
	samples := make([]store.JobRunSample, 0, len(events))
	for _, e := range events {
		if e.sample != nil {
			samples = append(samples, *e.sample)
		}
	}
	return tx.FoldJobRunStats(ctx, relayScope, samples)
}

func writeDrainRuns(ctx context.Context, tx Store, events []*batchEvent) error {
	runs := make([]store.OutboxLogDrainRun, 0, len(events))
	for _, e := range events {
		if e.drainRun != nil {
			runs = append(runs, *e.drainRun)
		}
	}
	return tx.CreateOutboxLogDrainRuns(ctx, relayScope, runs)
}

func writeEntries(ctx context.Context, tx Store, events []*batchEvent) error {
	return tx.AppendAuditEventsUnannounced(ctx,
		lo.Map(events, func(e *batchEvent, _ int) *domain.AuditEvent { return e.entry })...)
}

// sinkState is what the leader remembers of one sink.
type sinkState struct {
	// down means that the passes do not try the sink and note what it misses. A
	// retry ends it, the first one at until.
	down     bool
	until    time.Time
	failures int
	// timedOut means that the sink did not answer in time, so the next retry tries
	// one event and does not make the passes wait longer than that.
	timedOut bool
	// lastWrote is when the sink last took a row. A try that failed counts against
	// its event only with this proof that the sink works.
	lastWrote time.Time
	// owing means that the sink may be owed events, and retryAt when to look.
	owing   bool
	retryAt time.Time
}

// due reports whether the sink is to be tried with what it is owed.
func (s *sinkState) due(now time.Time) bool {
	return s.owing && !now.Before(s.retryAt) && (!s.down || !now.Before(s.until))
}

// sinkStates is the memory of one leader. The zero value is a new leader's. One
// goroutine uses it, and a change is made only once its transaction committed.
type sinkStates struct {
	of      [len(rowSinks)]sinkState
	checkAt time.Time
}

// sinkWork is what a pass has for one sink: the events whose rows it writes, and
// the ones that join what the sink is owed.
type sinkWork struct {
	write, join []*batchEvent
}

// share gives each sink its events. A sink that is down is owed all of them, and
// an event behind one that the sink is owed waits there, so the sink gets the
// events of one object in order.
func share(events []*batchEvent, sinks *sinkStates) [len(rowSinks)]sinkWork {
	var work [len(rowSinks)]sinkWork
	for k := range rowSinks {
		for _, e := range events {
			switch {
			case !rowSinks[k].wants(e):
			case sinks.of[k].down || slices.Contains(e.event.OwedSinks, rowSinks[k].name):
				work[k].join = append(work[k].join, e)
			default:
				work[k].write = append(work[k].write, e)
			}
		}
	}
	return work
}

// failedTry is an event whose rows a sink refused.
type failedTry struct {
	event *batchEvent
	err   error
}

// sinkResult is what one transaction did for one sink.
type sinkResult struct {
	wrote  []*batchEvent
	failed []failedTry
	// missed are the events that were not tried.
	missed []*batchEvent
	// down means that nothing could be written, so the rest was not tried, and
	// timedOut that a statement ran into its time limit.
	down, timedOut bool
	// cause is the error that showed the sink to be down.
	cause error
}

func (s *sinkResult) owes() bool { return len(s.failed) > 0 || len(s.missed) > 0 }

// proves reports whether the result, or the sink since the try at triedAt, shows
// that the sink works, so that a failed try is the event's own.
func (s *sinkState) proves(result *sinkResult, triedAt *time.Time) bool {
	return len(result.wrote) > 0 || (triedAt != nil && s.lastWrote.After(*triedAt))
}

// learn takes in the result of a transaction that committed at now.
func (r *Relay) learn(sinks *sinkStates, k int, result *sinkResult, now time.Time) {
	s, name := &sinks.of[k], rowSinks[k].name
	if len(result.wrote) > 0 {
		s.lastWrote = now
	}
	switch {
	case result.down:
		if !s.down {
			r.cfg.Logger.Error("a sink of the outbox relay does not take its rows; the others go on, and what it misses is kept",
				"sink", name, "error", describe(&sinkError{sink: name, err: result.cause}))
		}
		s.failures++
		s.down, s.timedOut = true, result.timedOut
		longest := sinkRefusedBackoff
		if result.timedOut {
			longest = sinkMaxBackoff
		}
		s.until = now.Add(min(backoff(s.failures), longest))
	case len(result.wrote) > 0:
		if s.down {
			r.cfg.Logger.Info("a sink of the outbox relay takes its rows again", "sink", name)
		}
		s.down, s.timedOut, s.failures = false, false, 0
	}
	if result.owes() && !s.owing {
		s.owing, s.retryAt = true, now.Add(owedCheckInterval)
		sinks.checkAt = s.retryAt
	}
}

// tryOut writes the rows of events to sink k, each try under a savepoint: all
// together, then one event at a time, so that one the sink refuses holds back
// only the later events of its own object. together is the error of a try with all
// of them that the caller already made, if any.
func (r *Relay) tryOut(ctx context.Context, tx Store, k int, events []*batchEvent, together error) (sinkResult, error) {
	if len(events) == 0 {
		return sinkResult{}, nil
	}
	if together == nil {
		if together = trySink(ctx, tx, k, events); together == nil {
			return sinkResult{wrote: events}, nil
		}
	}
	if ctx.Err() != nil {
		return sinkResult{}, ctx.Err()
	}
	if timedOut(together) {
		return sinkResult{missed: events, down: true, timedOut: true, cause: together}, nil
	}
	result := tryEach(ctx, tx, k, events)
	return result, ctx.Err()
}

func trySink(ctx context.Context, tx Store, k int, events []*batchEvent) error {
	return tx.InTx(ctx, func(savepoint Store) error { return rowSinks[k].write(ctx, savepoint, events) })
}

// tryEach writes the rows of one event at a time. Its result says nothing when ctx
// has ended.
func tryEach(ctx context.Context, tx Store, k int, events []*batchEvent) sinkResult {
	var result sinkResult
	blocked := make(map[aggregateKey]bool)
	for i, e := range events {
		if blocked[e.aggregate()] {
			result.missed = append(result.missed, e)
			continue
		}
		err := trySink(ctx, tx, k, []*batchEvent{e})
		if err == nil {
			result.wrote = append(result.wrote, e)
			continue
		}
		if ctx.Err() != nil {
			return sinkResult{}
		}
		blocked[e.aggregate()] = true
		result.failed = append(result.failed, failedTry{event: e, err: err})
		result.timedOut = timedOut(err)
		if result.timedOut || (len(result.wrote) == 0 && len(result.failed) == sinkProbes) {
			result.down, result.cause = true, err
			result.missed = append(result.missed, events[i+1:]...)
			return result
		}
	}
	if len(result.wrote) == 0 {
		result.down, result.cause = true, result.failed[0].err
	}
	return result
}

// timedOut reports whether a statement was ended by one of its time limits, so
// that one more try would wait as long again.
func timedOut(err error) bool {
	err = store.ClassifyDBError(err)
	return errors.Is(err, store.ErrLockTimeout) || errors.Is(err, store.ErrStatementTimeout)
}

// owedNote is the note of an event that sink k was not tried with.
func owedNote(k int, event *store.OutboxEvent, now time.Time) store.OwedSinkEvent {
	return store.OwedSinkEvent{
		EventID: event.ID, Sink: rowSinks[k].name, ProjectID: event.ProjectID,
		AggregateType: event.AggregateType, AggregateID: event.AggregateID, Seq: event.Seq, NextAttemptAt: now,
	}
}

// missedTry is the note of an event after a try that failed at now. counts says
// that the try is held against the event; the relay gives up on it after
// MaxAttempts of those.
func (r *Relay) missedTry(ctx context.Context, note store.OwedSinkEvent, cause error, counts bool, now time.Time) store.OwedSinkEvent {
	failure := &sinkError{sink: note.Sink, err: cause}
	recordSinkError(ctx, note.Sink)
	if counts {
		note.Attempts++
	}
	note.TriedAt, note.Error = &now, describe(failure)
	note.NextAttemptAt = now.Add(backoff(note.Attempts))
	if counts && deadletter.Exhausted(note.Attempts, r.cfg.MaxAttempts) {
		note.Failed = true
		r.cfg.Logger.ErrorContext(ctx, "outbox event given up on for one sink", "event_id", note.EventID, "sink", note.Sink,
			"project_id", note.ProjectID, "attempts", note.Attempts, "error", note.Error)
		return note
	}
	r.cfg.Logger.WarnContext(ctx, "outbox event not written to a sink", "event_id", note.EventID, "sink", note.Sink,
		"project_id", note.ProjectID, "attempts", note.Attempts, "error", note.Error)
	return note
}

// owedNotes are the notes a pass leaves for what its sinks did not get.
func (r *Relay) owedNotes(ctx context.Context, results *[len(rowSinks)]sinkResult, sinks *sinkStates, now time.Time) []store.OwedSinkEvent {
	var notes []store.OwedSinkEvent
	for k := range results {
		result := &results[k]
		for _, e := range result.missed {
			notes = append(notes, owedNote(k, &e.event, now))
		}
		for _, try := range result.failed {
			notes = append(notes, r.missedTry(ctx, owedNote(k, &try.event.event, now), try.err, sinks.of[k].proves(result, nil), now))
		}
	}
	return notes
}

// retryOwed makes at most one retry for each sink that is owed events and may be
// tried, and reports whether another may find more. It runs between passes and
// never beside one: a feed row takes its number from the order of the commits.
// Its errors end nothing but the retry, so a sink never stops the passes.
func (r *Relay) retryOwed(ctx context.Context, fence int64, sinks *sinkStates) (bool, error) {
	now := r.now()
	if !now.Before(sinks.checkAt) {
		if err := r.lookForOwed(ctx, sinks, now); err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			r.cfg.Logger.ErrorContext(ctx, "read what sinks are owed", "error", err)
		}
	}
	more := false
	for k := range rowSinks {
		s := &sinks.of[k]
		if !s.due(now) {
			continue
		}
		progress, err := r.retrySink(ctx, fence, k, sinks)
		switch {
		case ctx.Err() != nil:
			return false, ctx.Err()
		case errors.Is(err, errFenced):
			return false, err
		case err != nil:
			r.cfg.Logger.ErrorContext(ctx, "retry of what a sink is owed failed", "sink", rowSinks[k].name, "error", err)
		}
		if !progress {
			s.retryAt = now.Add(owedCheckInterval)
		}
		more = more || progress
	}
	return more, nil
}

// lookForOwed learns which sinks are owed events.
func (r *Relay) lookForOwed(ctx context.Context, sinks *sinkStates, now time.Time) error {
	sinks.checkAt = now.Add(owedCheckInterval)
	oldest, err := r.oldestOwed(ctx)
	if err != nil {
		return err
	}
	for k := range rowSinks {
		s := &sinks.of[k]
		if _, s.owing = oldest[rowSinks[k].name]; !s.owing {
			// Nothing is left to try the sink with, so the next pass does.
			s.down = false
		}
	}
	if len(oldest) == 0 {
		sinks.checkAt = now.Add(owedIdleCheckInterval)
	}
	return nil
}

// oldestOwed returns since when each sink is owed its oldest event.
func (r *Relay) oldestOwed(ctx context.Context) (map[string]time.Time, error) {
	var oldest map[string]time.Time
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		if err := tx.EnterPlatformScope(ctx); err != nil {
			return err
		}
		var err error
		oldest, err = tx.OldestOwedSinkEvents(ctx, relayScope, rowSinkNames)
		return err
	})
	return oldest, err
}

var rowSinkNames = lo.Map(rowSinks[:], func(s rowSink, _ int) string { return s.name })

// retried is what the transaction of a retry leaves for after the commit.
type retried struct {
	result sinkResult
	// cleared counts the notes that are gone, also those with nothing to write.
	cleared int
}

// retrySink writes a batch of what sink k is owed, and reports whether it got
// further and may go on.
func (r *Relay) retrySink(ctx context.Context, fence int64, k int, sinks *sinkStates) (bool, error) {
	var out retried
	now := r.now()
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		if err := tx.EnterPlatformScope(ctx); err != nil {
			return err
		}
		if err := holdFence(ctx, tx, fence); err != nil {
			return err
		}
		return r.writeOwed(ctx, tx, k, &sinks.of[k], now, &out)
	})
	if err != nil {
		return false, fmt.Errorf("write owed sink events: %w", err)
	}
	r.learn(sinks, k, &out.result, now)
	r.afterWrites(ctx, k, out.result.wrote)
	if k == jobStatsSink {
		r.wakeSLOs(out.result.wrote)
	}
	return out.cleared > 0 && !out.result.down, nil
}

// writeOwed does the work of a retry, in its transaction. The rows and the end of their notes
// commit together, so a retry cut short at any point writes nothing twice.
func (r *Relay) writeOwed(ctx context.Context, tx Store, k int, state *sinkState, now time.Time, out *retried) error {
	if err := tx.LimitSinkWrites(ctx); err != nil {
		return err
	}
	sink := rowSinks[k].name
	owed, err := tx.ListOwedSinkEvents(ctx, relayScope, sink, now, r.retryLimit(state))
	if err != nil || len(owed) == 0 {
		return err
	}

	started := time.Now()
	notes, events, cleared := readOwed(owed)
	if events, err = r.plan(ctx, tx, events); err != nil {
		return err
	}
	var (
		failed  []store.OwedSinkEvent
		toWrite []*batchEvent
	)
	for _, e := range events {
		switch {
		case e.err != nil:
			// The rows cannot be built, which no state of the sink explains.
			failed = append(failed, r.missedTry(ctx, notes[e.event.ID], e.err, true, now))
		case rowSinks[k].wants(e):
			toWrite = append(toWrite, e)
		default:
			cleared = append(cleared, e.event.ID)
		}
	}
	if out.result, err = r.tryOut(ctx, tx, k, toWrite, nil); err != nil {
		return err
	}
	for _, e := range out.result.wrote {
		cleared = append(cleared, e.event.ID)
		endDelivery(ctx, e, nil, started)
	}
	for _, try := range out.result.failed {
		note := notes[try.event.event.ID]
		failed = append(failed, r.missedTry(ctx, note, try.err, state.proves(&out.result, note.TriedAt), now))
		endDelivery(ctx, try.event, &sinkError{sink: sink, err: try.err}, started)
	}
	out.cleared = len(cleared)
	return tx.SettleOwedSinkEvents(ctx, relayScope, sink, cleared, failed, now)
}

// retryLimit is how many events a retry takes. After a timeout it is one, so that
// the retry does not hold up the passes longer than one statement may take.
func (r *Relay) retryLimit(state *sinkState) int {
	if state.timedOut {
		return 1
	}
	return r.cfg.BatchSize
}

// readOwed returns the notes by event and their events to plan. The ids in gone are
// of events that no longer exist, which leaves nothing to write.
func readOwed(owed []store.OwedSinkEvent) (notes map[string]store.OwedSinkEvent, events []*batchEvent, gone []string) {
	notes = make(map[string]store.OwedSinkEvent, len(owed))
	events = make([]*batchEvent, 0, len(owed))
	for i := range owed {
		note := owed[i]
		if note.Event == nil {
			gone = append(gone, note.EventID)
			continue
		}
		notes[note.EventID] = note
		events = append(events, readEvent(*note.Event))
	}
	return notes, events, gone
}

// afterWrites does what follows the commit of rows of sink k: finished runs are
// counted, and the Record entries, which were appended without an event of their
// own, are forwarded to the log drain.
func (r *Relay) afterWrites(ctx context.Context, k int, wrote []*batchEvent) {
	switch k {
	case jobStatsSink:
		if len(wrote) > 0 {
			outboxMetrics().counted.Add(ctx, int64(len(wrote)))
		}
	case recordSink:
		if r.cfg.Drain == nil {
			return
		}
		entries := make([]domain.AuditEvent, 0, len(wrote))
		for _, e := range wrote {
			if e.entry != nil {
				entries = append(entries, *e.entry)
			}
		}
		if len(entries) > 0 {
			// The events are marked, so a relay that is stopping still hands them over.
			r.cfg.Drain.Enqueue(context.WithoutCancel(ctx), entries...)
		}
	}
}

// now is the relay's clock, at the precision PostgreSQL keeps, so that a time
// read back compares with one in memory.
func (r *Relay) now() time.Time { return r.cfg.Now().UTC().Truncate(time.Microsecond) }
