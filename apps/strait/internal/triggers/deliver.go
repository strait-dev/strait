package triggers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

// delivery is the state of one send.
type delivery struct {
	req    *SendRequest
	scope  store.ProjectScope
	source *domain.EventSource
	event  *domain.InboundEvent
	window time.Duration
	// replayKey is the claim of a verified signature, empty when there is none.
	replayKey string
	// replayed means an earlier send carried the signature, so this one may only do what is left of that event.
	replayed bool

	duplicate bool
	// outcomes are stored with the event.
	outcomes       []domain.InboundEventOutcome
	sendersChanged bool
	started        int
	failed         int
	// taken counts the targets this send handed the event to, whatever they did with it.
	taken     int
	unreached int
	wakes     Wakes
	refused   []RefusedTarget
}

// keyEvent is the event as the waits get it, with the payload of this send. It reaches the waits of every kind of run.
func (d *delivery) keyEvent(except []string) *domain.KeyEvent {
	sender := d.req.Sender
	return &domain.KeyEvent{
		ProjectID: d.event.ProjectID, EventKey: d.req.Key, Payload: d.req.Payload, SentBy: sender.Identity, SendKey: d.sendKey(),
		Reach: domain.EventReach{
			EnvironmentID: sender.EnvironmentID, AnyEnvironment: sender.EnvironmentID == "", ExceptEnvironmentIDs: except,
			Jobs: true, Pipelines: true,
		},
	}
}

func (d *delivery) record(outcome domain.InboundEventOutcome) {
	i := slices.IndexFunc(d.outcomes, func(o domain.InboundEventOutcome) bool { return o.SubscriptionID == outcome.SubscriptionID })
	if i < 0 {
		d.outcomes = append(d.outcomes, outcome)
		return
	}
	d.outcomes[i] = outcome
}

// deliver stores the event and hands it to its targets, each in a savepoint of its own, so one that fails leaves the
// others in place. The outcomes are stored with the event, and a repeat reads from them what is left to do.
func (s *Service) deliver(ctx context.Context, tx store.DBTX, d *delivery) error {
	if err := s.accept(ctx, d); err != nil {
		return err
	}
	if d.source != nil {
		if err := s.startRuns(ctx, tx, d); err != nil {
			return err
		}
	}
	if err := s.wake(ctx, d); err != nil {
		return err
	}
	if d.replayed && d.taken == 0 {
		return ErrSignatureReplayed
	}
	if err := saveSenders(ctx, tx, d); err != nil {
		return err
	}
	if err := s.releaseSignature(ctx, d); err != nil {
		return err
	}
	return s.cfg.Store.SetEventOutcomes(ctx, d.scope, d.event.ID, d.outcomes)
}

// accept claims the signature and stores the event, or reads the one the dedupe key belongs to.
func (s *Service) accept(ctx context.Context, d *delivery) error {
	if err := s.claimSignature(ctx, d); err != nil {
		return err
	}
	duplicate, err := s.cfg.Store.AcceptEvent(ctx, d.scope, d.event, d.window)
	if err != nil {
		return err
	}
	d.duplicate, d.outcomes = duplicate, slices.Clone(d.event.Outcomes)
	if d.replayed && (!duplicate || d.senders().Signature != d.replayKey) {
		return ErrSignatureReplayed
	}
	return nil
}

// releaseSignature gives the claim of a signature back when a target failed, because the sender is asked to send the
// same again. A signature that was used before needs no claim for what is left of its event.
func (s *Service) releaseSignature(ctx context.Context, d *delivery) error {
	if d.failed == 0 || d.replayKey == "" || d.replayed {
		return nil
	}
	if _, err := s.cfg.Store.DeleteIdempotencyKey(ctx, d.scope, d.replayKey); err != nil {
		return fmt.Errorf("release the replay claim: %w", err)
	}
	return nil
}

func saveSenders(ctx context.Context, tx store.DBTX, d *delivery) error {
	if !d.sendersChanged || tx == nil {
		return nil
	}
	if !d.duplicate {
		d.keep(func(s *domain.EventSenders) { s.Signature = d.replayKey })
	}
	return store.SetEventSenders(ctx, tx, d.scope, d.event.ID, d.event.Senders)
}

// claimSignature takes the replay claim in the transaction that stores the event, so a send that does not commit
// leaves none (specs/event-signature). A signature that was used may still do what is left of the event it was used for.
func (s *Service) claimSignature(ctx context.Context, d *delivery) error {
	if d.replayKey == "" {
		return nil
	}
	err := s.cfg.Store.ClaimEventSignature(ctx, d.scope, d.replayKey, replayWindow(d.source.SignatureAlgorithm))
	if errors.Is(err, store.ErrEventSignatureUsed) {
		d.replayed = true
		return nil
	}
	return err
}

func (s *Service) startRuns(ctx context.Context, tx store.DBTX, d *delivery) error {
	eventTriggers, err := s.cfg.Store.ListEventSubscriptionsBySource(ctx, d.scope, d.source.ID)
	if err != nil {
		return fmt.Errorf("list event triggers: %w", err)
	}
	var rejected []domain.InboundEventOutcome
	for i := range eventTriggers {
		if !eventTriggers[i].Enabled || !d.targetDue(eventTriggers[i].ID) {
			continue
		}
		outcome, decided := s.startRun(ctx, d, &eventTriggers[i])
		if !decided {
			continue
		}
		d.taken++
		d.record(outcome)
		switch outcome.Result {
		case domain.InboundEventFailed:
			d.failed++
		case domain.InboundEventRejected:
			rejected = append(rejected, outcome)
		default:
		}
	}
	return runs.PublishEventRejections(ctx, tx, d.event, rejected)
}

// startRun hands the event to one event trigger, with the payload of this send. decided is false when no outcome is
// stored: the filter does not select the event, or the sender's environment does not cover the target. A target is
// checked before its filter, so a sender that does not reach it decides nothing with its payload.
func (s *Service) startRun(ctx context.Context, d *delivery, trigger *domain.EventSubscription) (outcome domain.InboundEventOutcome, decided bool) {
	outcome = domain.InboundEventOutcome{SubscriptionID: trigger.ID, TargetType: trigger.TargetType, TargetID: trigger.TargetID}
	reached, err := d.req.Sender.reaches(ctx, trigger.TargetType, trigger.TargetID)
	if err != nil {
		d.decideTarget(trigger.ID)
		return d.settle(outcome, err), true
	}
	match, err := s.cfg.Match(trigger.FilterExpr, d.req.Payload)
	if !reached {
		if err == nil && match {
			d.refused = append(d.refused, RefusedTarget{EventTriggerID: trigger.ID, TargetType: trigger.TargetType, TargetID: trigger.TargetID})
		}
		d.leaveDue(trigger)
		return outcome, false
	}
	d.decideTarget(trigger.ID)
	if err != nil {
		return d.settle(outcome, &RefusedError{Reason: "filter_error", Err: err}), true
	}
	if !match {
		return outcome, false
	}
	starter, ok := s.cfg.Starters[trigger.TargetType]
	if !ok {
		return d.settle(outcome, &RefusedError{Reason: "unknown_target_type"}), true
	}

	var started Started
	err = s.inSavepoint(ctx, func(ctx context.Context, tx store.DBTX) error {
		if err := s.checkProject(ctx, d.scope); err != nil {
			return err
		}
		var err error
		started, err = starter.Start(ctx, tx, Start{
			Scope: d.scope, TargetID: trigger.TargetID, Payload: d.req.Payload,
			Key: "event:" + d.event.ID + ":" + trigger.ID, CreatedBy: "event_subscription:" + trigger.ID,
		})
		return err
	})
	if err != nil {
		return d.settle(outcome, err), true
	}
	outcome.Result, outcome.RunID = domain.InboundEventStarted, started.RunID
	if !started.Existing {
		d.started++
	}
	return outcome, true
}

func (s *Service) checkProject(ctx context.Context, scope store.ProjectScope) error {
	if s.cfg.AcceptsRuns == nil {
		return nil
	}
	accepts, err := s.cfg.AcceptsRuns(ctx, scope)
	if err != nil {
		return fmt.Errorf("read project state: %w", err)
	}
	if !accepts {
		return &RefusedError{Reason: reasonProjectClosed}
	}
	return nil
}

// wake gives the waits this sender reaches their event, or stores the events of one page of its key prefix. Their
// delivery timers are written with them, so a crash after the commit loses no wake. A new event is addressed to the
// waits itself. What a later sender has for the waits it is the first to reach has a payload of its own, so it is
// stored beside the event.
func (s *Service) wake(ctx context.Context, d *delivery) error {
	due, except := d.waitsDue()
	if !due {
		_, d.wakes = d.waitAnswer()
		return nil
	}
	if d.req.Key == "" && d.req.KeyPrefix == "" {
		// A failed send to the waits stays due for the sender that has their key.
		if waitSenderOf(d.waitSenders(), d.req.Sender.EnvironmentID) == nil {
			d.decideWaits("")
		}
		return nil
	}
	d.taken++
	err := s.sendKeyed(ctx, d, except)
	switch {
	case err == nil:
	case d.source == nil || errors.Is(err, store.ErrInboundEventInFlight):
		// The waits are all this event is for, or a sender is at the same send, so nothing of it is kept.
		return err
	default:
		slog.Error("event send: the waits failed", "event_id", d.event.ID, "project_id", d.event.ProjectID, "error", err)
		d.failed++
		d.decideWaits(domain.InboundEventFailed)
		return nil
	}
	if d.req.Key != "" {
		d.wakes.Sent = 1
	}
	d.decideWaits(domain.InboundEventSent)
	return nil
}

func (s *Service) sendKeyed(ctx context.Context, d *delivery, except []string) error {
	event := d.keyEvent(except)
	return s.inSavepoint(ctx, func(ctx context.Context, _ store.DBTX) error {
		switch {
		case d.req.KeyPrefix != "":
			// The store reads what each page of the send reached.
			event.Reach.ExceptEnvironmentIDs = nil
			return s.sendPage(ctx, d, event)
		case d.duplicate:
			return s.cfg.Store.SendKeyEvent(ctx, d.scope, event)
		default:
			event.ID = d.event.ID
			return s.cfg.Store.AddressEvent(ctx, d.scope, event)
		}
	})
}

// settle records a target that did not take the event. A refusal is final for this event; anything else is an error
// that a repeat can recover from.
func (d *delivery) settle(outcome domain.InboundEventOutcome, err error) domain.InboundEventOutcome {
	attrs := []any{
		"event_id", d.event.ID, "project_id", d.event.ProjectID, "event_trigger_id", outcome.SubscriptionID,
		"target_type", outcome.TargetType, "target_id", outcome.TargetID, "error", err,
	}
	if reason, final := refusalReason(err); final {
		slog.Info("event send: a target refused the event", append(attrs, "reason", reason)...)
		outcome.Result, outcome.Reason = domain.InboundEventRejected, reason
		return outcome
	}
	slog.Error("event send: a target failed", attrs...)
	outcome.Result, outcome.Reason = domain.InboundEventFailed, "start_failed"
	return outcome
}
