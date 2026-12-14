package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/events"
	"strait/internal/runs"
	"strait/internal/store"
)

const (
	// eventDispatchDedupeWindow is how long a sender's dedupe key names one event.
	eventDispatchDedupeWindow     = 24 * time.Hour
	eventDispatchMaxDedupeKeyLen  = 256
	eventDispatchAggregateType    = "event"
	eventDispatchWaitTargetType   = "wait"
	eventDispatchSignatureKeyName = "signature:"

	eventDispatchEnvironmentDenied = "environment_denied"
	eventDispatchPermissionDenied  = "permission_denied"
)

// DispatchEventRequest is one event sent to an event source.
type DispatchEventRequest struct {
	Source    string          `json:"source" validate:"required"`
	ProjectID string          `json:"project_id" validate:"required"`
	Payload   json.RawMessage `json:"payload"`
	// DedupeKey names the event. A second delivery with the same key within the
	// window starts nothing that already started. The Idempotency-Key header is
	// used when it is empty.
	DedupeKey string `json:"dedupe_key,omitempty" validate:"max=256"`
	// EventKey also delivers the payload to the wait registered under this key.
	EventKey string `json:"event_key,omitempty" validate:"max=512"`
}

type DispatchEventInput struct {
	Body DispatchEventRequest
}

// DispatchEventResponse says what one delivery of an event did. It is the body of
// a 200, and of the 503 that asks for a redelivery because a target failed.
type DispatchEventResponse struct {
	Dispatched int                          `json:"dispatched" doc:"Runs this delivery started"`
	Source     string                       `json:"source"`
	EventID    string                       `json:"event_id"`
	Duplicate  bool                         `json:"duplicate" doc:"An earlier delivery stored the event"`
	Results    []domain.InboundEventOutcome `json:"results" doc:"What each target did"`
}

type DispatchEventOutput struct {
	Body DispatchEventResponse
}

// eventDispatch is the state of one delivery inside its transaction.
type eventDispatch struct {
	source   *domain.EventSource
	scope    store.ProjectScope
	event    *domain.InboundEvent
	eventKey string
	// accepted means the database took the event, so a failure after it is not
	// about what the sender sent.
	accepted bool
	// duplicate means an earlier delivery stored the event, so only the targets
	// that failed then are tried again.
	duplicate bool

	// refused lists the matching subscriptions outside the caller's environment.
	// They go on the audit event only: nothing about them is stored or answered.
	refused []map[string]string

	outcomes []domain.InboundEventOutcome
	started  int
	failed   int
}

//nolint:gocognit,gocyclo,maintidx,cyclop // Signature, scope and idempotency checks of an inbound event stay in order in one place.
func (s *Server) handleDispatchEvent(ctx context.Context, input *DispatchEventInput) (*DispatchEventOutput, error) {
	req := input.Body
	if err := validatePayloadSize(req.Payload); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if req.EventKey != "" {
		if msg := validateEventKey(req.EventKey); msg != "" {
			return nil, huma.Error400BadRequest(msg)
		}
	}
	if req.DedupeKey == "" {
		if r := requestFromContext(ctx); r != nil {
			req.DedupeKey = r.Header.Get("Idempotency-Key")
		}
		if len(req.DedupeKey) > eventDispatchMaxDedupeKeyLen {
			return nil, huma.Error400BadRequest(fmt.Sprintf("Idempotency-Key must be at most %d characters", eventDispatchMaxDedupeKeyLen))
		}
	}

	source, err := s.loadDispatchEventSource(ctx, req)
	if err != nil {
		return nil, err
	}
	scope, err := store.NewProjectScope(source.ProjectID)
	if err != nil {
		return nil, huma.Error404NotFound("event source not found")
	}
	replayKey, err := s.verifyEventSourceSignature(ctx, source, req.Payload)
	if err != nil {
		return nil, err
	}

	// A signed delivery without a key of its own is named by its signature, so a
	// redelivery after a failure resumes the same event.
	window := eventDispatchDedupeWindow
	dedupeKey := req.DedupeKey
	if dedupeKey == "" && replayKey != "" {
		dedupeKey, window = eventDispatchSignatureKeyName+replayKey, eventSourceReplayTTL(source.SignatureAlgorithm)
	}

	d := &eventDispatch{
		source:   source,
		scope:    scope,
		eventKey: req.EventKey,
		event: &domain.InboundEvent{
			ID:        uuid.Must(uuid.NewV7()).String(),
			ProjectID: source.ProjectID,
			SourceID:  source.ID,
			DedupeKey: dedupeKey,
			Payload:   req.Payload,
		},
	}
	err = s.inSavepoint(ctx, nil, func(txCtx context.Context, tx store.DBTX) error {
		return s.fanOutEvent(txCtx, tx, d, window)
	})
	if errors.Is(err, store.ErrInboundEventInFlight) {
		return nil, triggerRefusal(http.StatusConflict, ErrorCodeConflict,
			"this event is being dispatched; retry", "event_in_flight")
	}
	// The replay claim was committed on its own. Release it when the sender has a
	// reason to send the same delivery again, or the retry would be refused.
	if err != nil || d.failed > 0 {
		s.releaseEventSourceSignatureReplay(ctx, source.ProjectID, replayKey)
	}
	if err != nil {
		// An event the database refuses would be refused again, so the sender
		// is told what is wrong with it instead of being asked to redeliver.
		if _, _, refused := store.RefusalOf(err); refused && !d.accepted {
			return nil, internalError("failed to store the event", err)
		}
		slog.Error("event dispatch failed, event not accepted",
			"source_id", source.ID, fieldProjectID, source.ProjectID, wordFailed, d.failed, fieldError, err)
		return nil, huma.Error503ServiceUnavailable("failed to dispatch the event; retry")
	}

	details := map[string]any{
		"source_name":    req.Source,
		"dispatched":     d.started,
		fieldPayloadSize: len(req.Payload),
	}
	if len(d.refused) > 0 {
		details["refused_targets"] = d.refused
	}
	s.emitAuditEventAsync(ctx, domain.AuditActionEventSourceDispatched, "event_source", source.ID, details)

	response := DispatchEventResponse{
		Dispatched: d.started,
		Source:     req.Source,
		EventID:    d.event.ID,
		Duplicate:  d.duplicate,
		Results:    s.eventDispatchVisibleOutcomes(ctx, d),
	}
	if d.failed > 0 {
		retryable := dedupeKey != ""
		slog.Warn("event dispatch: a target failed",
			"source_id", source.ID, fieldProjectID, source.ProjectID, "event_id", d.event.ID,
			wordFailed, d.failed, "redelivery_asked", retryable)
		// Without a key or a signature a redelivery is a new event, which would
		// start the targets that succeeded a second time.
		if !retryable {
			return &DispatchEventOutput{Body: response}, nil
		}
		// The event and the targets that succeeded must outlive the 503.
		commitRequestTxOnServerError(ctx)
		return nil, &rawStatusError{status: http.StatusServiceUnavailable, body: response}
	}
	return &DispatchEventOutput{Body: response}, nil
}

// fanOutEvent stores the event and hands it to every target. Each target writes
// in a savepoint of its own, so one that fails leaves the others in place.
//
//nolint:gocognit,gocyclo,maintidx,cyclop // Fan-out records one durable outcome per target; the paths stay together.
func (s *Server) fanOutEvent(ctx context.Context, tx store.DBTX, d *eventDispatch, window time.Duration) error {
	duplicate, err := s.eventSourceStore().AcceptEvent(ctx, d.scope, d.event, window)
	if err != nil {
		return err
	}
	d.accepted, d.duplicate = true, duplicate
	d.outcomes = append([]domain.InboundEventOutcome{}, d.event.Outcomes...)

	subs, err := s.eventSourceStore().ListEventSubscriptionsBySource(ctx, d.scope, d.source.ID)
	if err != nil {
		return fmt.Errorf("list subscriptions: %w", err)
	}

	var rejected []domain.InboundEventOutcome
	record := func(outcome domain.InboundEventOutcome, callerRefused bool) {
		// Only failed targets are due on a redelivery. A refusal of this caller
		// says nothing about the target, so the failure stays for a caller that
		// may act on it.
		if d.duplicate && callerRefused {
			return
		}
		switch outcome.Result {
		case domain.InboundEventStarted, domain.InboundEventWoke:
		case domain.InboundEventFailed:
			d.failed++
		case domain.InboundEventRejected:
			if outcome.TargetType != eventDispatchWaitTargetType {
				rejected = append(rejected, outcome)
			}
		}
		i := slices.IndexFunc(d.outcomes, func(o domain.InboundEventOutcome) bool {
			return o.SubscriptionID == outcome.SubscriptionID
		})
		if i < 0 {
			d.outcomes = append(d.outcomes, outcome)
			return
		}
		d.outcomes[i] = outcome
	}
	// due reports whether the target has yet to see the event.
	due := func(subscriptionID string) bool {
		if !d.duplicate {
			return true
		}
		return slices.ContainsFunc(d.event.Outcomes, func(o domain.InboundEventOutcome) bool {
			return o.SubscriptionID == subscriptionID && o.Result == domain.InboundEventFailed
		})
	}

	for i := range subs {
		if !subs[i].Enabled || !due(subs[i].ID) {
			continue
		}
		if outcome, matched := s.dispatchEventSubscription(ctx, d, &subs[i]); matched {
			record(outcome, outcome.Reason == eventDispatchPermissionDenied)
		}
	}
	// The wait has no subscription, so it is recorded under the empty id.
	if d.eventKey != "" && due("") {
		record(s.dispatchEventToWait(ctx, d))
	}

	if err := publishEventDispatchRejections(ctx, tx, d, rejected); err != nil {
		return err
	}
	return s.eventSourceStore().SetEventOutcomes(ctx, d.scope, d.event.ID, d.outcomes)
}

// publishEventDispatchRejections announces every run the event did not start. The
// event row stays locked until commit, which orders the events of one aggregate.
func publishEventDispatchRejections(ctx context.Context, tx store.DBTX, d *eventDispatch, rejected []domain.InboundEventOutcome) error {
	// A store without transactions has no outbox to write to.
	if tx == nil || len(rejected) == 0 {
		return nil
	}
	outbox, ok := tx.(store.OutboxTx)
	if !ok {
		return fmt.Errorf("publish rejected triggers: %w", events.ErrNoTransaction)
	}
	published := make([]events.Event, 0, len(rejected))
	for _, outcome := range rejected {
		published = append(published, events.Event{
			ProjectID:     d.source.ProjectID,
			Topic:         domain.TriggerRejectedTopic,
			AggregateType: eventDispatchAggregateType,
			AggregateID:   d.event.ID,
			Payload: map[string]string{
				"event_id":          d.event.ID,
				"source_id":         d.source.ID,
				fieldSubscriptionID: outcome.SubscriptionID,
				fieldTargetType:     outcome.TargetType,
				fieldTargetID:       outcome.TargetID,
				fieldReason:         outcome.Reason,
			},
		})
	}
	if err := events.Publish(ctx, outbox, published...); err != nil {
		return fmt.Errorf("publish rejected triggers: %w", err)
	}
	return nil
}

// eventDispatchVisibleOutcomes is what the caller may be told. A caller bound to
// an environment sees nothing outside it, including what an earlier delivery by
// another caller did.
func (s *Server) eventDispatchVisibleOutcomes(ctx context.Context, d *eventDispatch) []domain.InboundEventOutcome {
	actor := accessActor(ctx)
	if actor.EnvironmentID == "" {
		return d.outcomes
	}
	visible := make([]domain.InboundEventOutcome, 0, len(d.outcomes))
	for _, outcome := range d.outcomes {
		if outcome.TargetType == eventDispatchWaitTargetType {
			// An earlier delivery's wait may be anywhere; this one's was checked.
			if !d.duplicate {
				visible = append(visible, outcome)
			}
			continue
		}
		if s.startTargets().CheckEnvironment(ctx, actor, outcome.TargetType, outcome.TargetID) == nil {
			visible = append(visible, outcome)
		}
	}
	return visible
}

// dispatchEventSubscription hands the event to one subscription. matched is false
// when the filter does not select the event or the caller's environment does not
// cover the target, neither of which records anything.
func (s *Server) dispatchEventSubscription(
	ctx context.Context,
	d *eventDispatch,
	sub *domain.EventSubscription,
) (outcome domain.InboundEventOutcome, matched bool) {
	outcome = domain.InboundEventOutcome{SubscriptionID: sub.ID, TargetType: sub.TargetType, TargetID: sub.TargetID}

	match, err := eventfilter.Eval(sub.FilterExpr, d.event.Payload)
	if err != nil {
		slog.Warn("event dispatch: filter evaluation failed",
			fieldSubscriptionID, sub.ID, "source_id", d.source.ID, fieldProjectID, d.source.ProjectID, fieldError, err)
		return eventDispatchRejected(outcome, "filter_error"), true
	}
	if !match {
		return outcome, false
	}
	if err := s.startTargets().CheckEnvironment(ctx, accessActor(ctx), sub.TargetType, sub.TargetID); err != nil {
		if !errors.Is(err, access.ErrForbidden) {
			return eventDispatchError(d, outcome, "lookup_failed", err), true
		}
		slog.Warn("event dispatch: target not started for this caller",
			fieldSubscriptionID, sub.ID, fieldTargetID, sub.TargetID, fieldProjectID, d.source.ProjectID, fieldError, err)
		d.refused = append(d.refused, map[string]string{
			fieldSubscriptionID: sub.ID, fieldTargetType: sub.TargetType, fieldTargetID: sub.TargetID,
			fieldReason: eventDispatchEnvironmentDenied,
		})
		return outcome, false
	}

	switch sub.TargetType {
	case fieldJob:
		return s.dispatchEventToJob(ctx, d, outcome), true
	case fieldWorkflow:
		return s.dispatchEventToWorkflow(ctx, d, outcome), true
	default:
		return eventDispatchRejected(outcome, "unknown_target_type"), true
	}
}

// eventDispatchKey is the idempotency key of the run one subscription starts for
// one event.
func eventDispatchKey(eventID, subscriptionID string) string {
	return "event:" + eventID + ":" + subscriptionID
}

func eventDispatchRejected(outcome domain.InboundEventOutcome, reason string) domain.InboundEventOutcome {
	outcome.Result, outcome.Reason = domain.InboundEventRejected, reason
	return outcome
}

// eventDispatchError records a target that did not take the event. Admission
// outcomes and caller errors are final for this event; anything else is an
// infrastructure error a redelivery can recover from.
func eventDispatchError(d *eventDispatch, outcome domain.InboundEventOutcome, step string, err error) domain.InboundEventOutcome {
	if reason, final := eventDispatchRejectReason(err); final {
		slog.Info("event dispatch: target rejected the event",
			fieldSubscriptionID, outcome.SubscriptionID, fieldTargetID, outcome.TargetID,
			fieldProjectID, d.source.ProjectID, fieldReason, reason, fieldError, err)
		return eventDispatchRejected(outcome, reason)
	}
	slog.Error("event dispatch: target failed",
		fieldSubscriptionID, outcome.SubscriptionID, fieldTargetID, outcome.TargetID,
		fieldProjectID, d.source.ProjectID, "step", step, fieldError, err)
	outcome.Result, outcome.Reason = domain.InboundEventFailed, step
	return outcome
}

func eventDispatchRejectReason(err error) (reason string, final bool) {
	if reason, ok := runs.RejectionReason(err); ok {
		return reason, true
	}
	var statusErr huma.StatusError
	if errors.As(err, &statusErr) && statusErr.GetStatus() < http.StatusInternalServerError {
		return "refused", true
	}
	return "", false
}

// dispatchEventToJob starts a run of the subscribed job. The run acts as the
// project through the subscription, whose creator is recorded on it.
//
//nolint:gocognit,gocyclo,maintidx,cyclop // Environment, admission and idempotency checks stay beside the enqueue.
func (s *Server) dispatchEventToJob(ctx context.Context, d *eventDispatch, outcome domain.InboundEventOutcome) domain.InboundEventOutcome {
	if !s.hasProjectPermission(ctx, domain.ScopeJobsTrigger) {
		return eventDispatchRejected(outcome, eventDispatchPermissionDenied)
	}

	job, err := s.tenantJob(ctx, outcome.TargetID)
	switch {
	case errors.Is(err, store.ErrJobNotFound):
		return eventDispatchRejected(outcome, "target_not_found")
	case err != nil:
		return eventDispatchError(d, outcome, "lookup_failed", err)
	case job == nil || job.ProjectID != d.source.ProjectID:
		return eventDispatchRejected(outcome, "target_not_found")
	}
	if err := runs.CheckJob(job); err != nil {
		return eventDispatchError(d, outcome, "lookup_failed", err)
	}
	if err := s.requireNewRunAllowed(ctx, job.ProjectID, job); err != nil {
		if _, final := eventDispatchRejectReason(err); final {
			return eventDispatchRejected(outcome, "project_not_accepting_runs")
		}
		return eventDispatchError(d, outcome, "lookup_failed", err)
	}
	projectQuota, err := s.quotaCache.Get(ctx, job.ProjectID)
	if err != nil {
		return eventDispatchError(d, outcome, "lookup_failed", err)
	}
	if err := s.checkTriggerDispatchPriority(ctx, job.ProjectID, 0); err != nil {
		return eventDispatchError(d, outcome, "lookup_failed", err)
	}
	if err := s.checkTriggerDailyCostBudget(ctx, job.ProjectID, projectQuota); err != nil {
		return eventDispatchError(d, outcome, "lookup_failed", err)
	}

	run := s.newEventRun(d, job, outcome.SubscriptionID)
	var result runs.TriggerResult
	err = s.inSavepoint(ctx, nil, func(txCtx context.Context, tx store.DBTX) error {
		return s.withTriggerLimitGuard(txCtx, job, projectQuota, func(guardCtx context.Context, guardTx store.DBTX) error {
			// The run must commit or roll back with the event, never on its own.
			if guardTx == nil {
				guardTx = tx
			}
			if _, err := s.holdForDependencies(guardCtx, run); err != nil {
				return err
			}
			var err error
			result, err = s.runTriggerer().Trigger(guardCtx, runs.TriggerRequest{
				Run:   run,
				Tx:    guardTx,
				Admit: s.admitWaitingRun(run),
			})
			return err
		})
	})
	if err != nil {
		return eventDispatchError(d, outcome, "enqueue_failed", err)
	}
	outcome.Result = domain.InboundEventStarted
	if result.Run != nil {
		outcome.RunID = result.Run.ID
	}
	if !result.Existing {
		d.started++
	}
	return outcome
}

// newEventRun builds the run a subscription's job gets for the event.
func (s *Server) newEventRun(d *eventDispatch, job *domain.Job, subscriptionID string) *domain.JobRun {
	var metadata map[string]string
	if dependencyKey := extractDependencyKey(d.event.Payload); dependencyKey != "" {
		metadata = map[string]string{dependencyKeyMetadata: dependencyKey}
	}
	return runs.NewRun(job, runs.Spec{
		Run: domain.JobRun{
			Payload:        d.event.Payload,
			Metadata:       metadata,
			TriggeredBy:    domain.TriggerEvent,
			CreatedBy:      "event_subscription:" + subscriptionID,
			IdempotencyKey: eventDispatchKey(d.event.ID, subscriptionID),
		},
		JobDefaults: true,
		DefaultTTL:  s.defaultRunTTL(),
	})
}

//nolint:gocognit,gocyclo,maintidx,cyclop // Environment and admission checks stay beside the workflow trigger.
func (s *Server) dispatchEventToWorkflow(ctx context.Context, d *eventDispatch, outcome domain.InboundEventOutcome) domain.InboundEventOutcome {
	if !s.hasProjectPermission(ctx, domain.ScopeWorkflowsTrigger) {
		return eventDispatchRejected(outcome, eventDispatchPermissionDenied)
	}

	wf, err := s.tenantWorkflow(ctx, outcome.TargetID)
	switch {
	case errors.Is(err, store.ErrWorkflowNotFound):
		return eventDispatchRejected(outcome, "target_not_found")
	case err != nil:
		return eventDispatchError(d, outcome, "lookup_failed", err)
	case wf == nil || wf.ProjectID != d.source.ProjectID:
		return eventDispatchRejected(outcome, "target_not_found")
	case s.workflowEngine == nil:
		return eventDispatchRejected(outcome, "workflows_unavailable")
	case !wf.Enabled:
		return eventDispatchRejected(outcome, "workflow_disabled")
	}

	key := store.TriggerKey{
		ProjectID:    d.source.ProjectID,
		Kind:         store.TriggerKeyWorkflow,
		DefinitionID: outcome.TargetID,
		Key:          eventDispatchKey(d.event.ID, outcome.SubscriptionID),
	}
	var runID string
	var existing bool
	err = s.inSavepoint(ctx, nil, func(txCtx context.Context, tx store.DBTX) error {
		claim := uuid.Must(uuid.NewV7()).String()
		if tx != nil {
			heldBy, err := store.ClaimTriggerKey(txCtx, tx, key, claim)
			if err != nil {
				return err
			}
			if heldBy != "" {
				runID, existing = heldBy, true
				return nil
			}
		}
		run, err := s.workflowEngine.TriggerWorkflow(txCtx, outcome.TargetID, d.source.ProjectID, d.event.Payload, fieldEvent, nil, nil)
		if err != nil {
			return err
		}
		if run == nil {
			return nil
		}
		runID = run.ID
		if tx == nil {
			return nil
		}
		return store.SetTriggerKeyRun(txCtx, tx, key, claim, run.ID)
	})
	if err != nil {
		return eventDispatchError(d, outcome, "trigger_failed", err)
	}
	outcome.Result, outcome.RunID = domain.InboundEventStarted, runID
	if !existing {
		d.started++
	}
	return outcome
}

// dispatchEventToWait wakes the wait registered under the event key, under the
// same checks as sending to it directly. callerRefused reports that this caller
// may not send to it, whatever the state of the wait.
//
//nolint:gocyclo,cyclop // The checks stay beside the durable resolution of the wait.
func (s *Server) dispatchEventToWait(ctx context.Context, d *eventDispatch) (outcome domain.InboundEventOutcome, callerRefused bool) {
	outcome = domain.InboundEventOutcome{TargetType: eventDispatchWaitTargetType}

	trigger, err := s.resolveEventTriggerByKey(ctx, d.eventKey, d.source.ProjectID)
	switch {
	case err != nil:
		return eventDispatchError(d, outcome, "lookup_failed", err), false
	case trigger == nil || trigger.ProjectID != d.source.ProjectID:
		return eventDispatchRejected(outcome, "wait_not_found"), false
	case requireEnvironmentMatch(ctx, trigger.EnvironmentID) != nil:
		return eventDispatchRejected(outcome, "wait_not_found"), true
	}
	outcome.TargetID = trigger.ID
	if s.requireEventTriggerMutationPermission(ctx, trigger, eventTriggerMutationSend) != nil {
		return eventDispatchRejected(outcome, eventDispatchPermissionDenied), true
	}
	if trigger.Status != domain.EventTriggerStatusWaiting {
		return eventDispatchRejected(outcome, "not_waiting"), false
	}
	match, err := eventfilter.Eval(trigger.FilterExpr, d.event.Payload)
	if err != nil {
		slog.Warn("event dispatch: wait filter evaluation failed",
			"event_trigger_id", trigger.ID, "source_id", d.source.ID, fieldProjectID, d.source.ProjectID, fieldError, err)
		return eventDispatchRejected(outcome, "filter_error"), false
	}
	if !match {
		return eventDispatchRejected(outcome, "filter_mismatch"), false
	}
	switch err := s.requireWaitJobReach(ctx, trigger); {
	case errors.Is(err, errRunJobOutOfReach):
		return eventDispatchRejected(outcome, eventDispatchEnvironmentDenied), true
	case err != nil:
		return eventDispatchError(d, outcome, "lookup_failed", err), false
	}

	err = s.inSavepoint(ctx, nil, func(txCtx context.Context, _ store.DBTX) error {
		return s.deliverEventToWait(txCtx, trigger, d.event.Payload, d.eventKey)
	})
	if err != nil {
		return eventDispatchError(d, outcome, "wake_failed", err), false
	}
	outcome.Result = domain.InboundEventWoke
	outcome.RunID = trigger.JobRunID
	if outcome.RunID == "" {
		outcome.RunID = trigger.WorkflowRunID
	}
	return outcome, false
}
