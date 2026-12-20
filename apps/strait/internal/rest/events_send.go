package rest

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/projects"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/triggers"
	"strait/internal/webhook"
	"strait/internal/workflows"
)

// SendEventsRequest is one event. It names a source, a key of waits or every key below a prefix, or a source with one
// of the two.
type SendEventsRequest struct {
	Source    string          `json:"source,omitempty" validate:"max=255" doc:"The event source whose event triggers see the event"`
	Key       string          `json:"key,omitempty" validate:"max=512" doc:"Also sends the event to every wait on this key, open now or opened later by a run that exists"`
	KeyPrefix string          `json:"key_prefix,omitempty" validate:"max=512" doc:"In place of key: sends the event to every open wait whose key starts with this"`
	After     string          `json:"after,omitempty" validate:"max=512" doc:"With key_prefix: the key to start after, as next_after of the previous answer. Leave source out then"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	DedupeKey string          `json:"dedupe_key,omitempty" validate:"max=256" doc:"Names the event for 24 hours, inside its source or, without one, the project. A second event with the same key does again only what failed. For an event of a source the Idempotency-Key header is used when it is empty"`
	ProjectID string          `json:"project_id,omitempty" doc:"The project of the caller, which is used when it is left out"`
}

// isEventOfSource reports an event that is stored under its idempotency key, so a second one is found for as long as
// the first is kept and only the targets that failed run again. Every other event is sent once by the replayed answer,
// which belongs to the caller: a key of another environment that picks the same header sends an event of its own.
func isEventOfSource(body []byte) bool {
	var event struct {
		Source string `json:"source"`
	}
	return json.Unmarshal(body, &event) == nil && event.Source != ""
}

type SendEventsInput struct {
	Body SendEventsRequest
}

// SendEventsResponse says what one event did. Its body is also that of the 503 that asks for the same event again
// because a target failed.
type SendEventsResponse struct {
	EventID   string `json:"event_id,omitempty" doc:"The stored event. A wait it ends carries its payload. A send by key_prefix alone stores one event for each key and has none of its own"`
	Source    string `json:"source,omitempty"`
	Key       string `json:"key,omitempty"`
	KeyPrefix string `json:"key_prefix,omitempty"`
	// Dispatched is of an event of a source, Duplicate and Results of a stored event.
	Dispatched *int            `json:"dispatched,omitempty" doc:"Runs this request started"`
	Duplicate  *bool           `json:"duplicate,omitempty" doc:"An earlier request stored the event"`
	Results    *[]EventOutcome `json:"results,omitempty" doc:"What each target did, over every request with this event"`
	Unreached  bool            `json:"unreached,omitempty" doc:"True when the event still waits for a key that may start the rest of what its source starts. Send the same event with such a key to start it"`
	// Sent, HasMore and NextAfter are of a send by prefix.
	Sent      *int64 `json:"sent,omitempty" doc:"Events stored, one for each key with the prefix that a wait is open on"`
	HasMore   *bool  `json:"has_more,omitempty" doc:"True when keys with the prefix after next_after still have an open wait: send again with after=next_after"`
	NextAfter string `json:"next_after,omitempty" doc:"The last key stored. Send it as after to reach the keys that are left"`
}

type SendEventsOutput struct {
	Body SendEventsResponse
}

// eventTransactions runs the writes of a send in the transaction of the request, or in one of their own.
type eventTransactions struct {
	APIStore

	server *Server
}

// WithTx implements triggers.Store.
func (e eventTransactions) WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	return e.server.inSavepoint(ctx, nil, fn)
}

// eventSender is the one send, with the engines and limits of this server.
func (s *Server) eventSender() (*triggers.Service, error) {
	starters := map[string]triggers.Starter{
		fieldJob: &triggers.Jobs{
			Store: s.store, Triggerer: s.runTriggerer(), Admission: s.triggerAdmission(), Quotas: s.quotaCache.Get,
			AdmitWaiting: func(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
				if s.runAdmission == nil {
					return nil
				}
				return s.runAdmission(ctx, tx, []*domain.JobRun{run})
			},
			DefaultTTL: s.defaultRunTTL(),
		},
		fieldPipeline: unavailableStarter("pipelines_unavailable"),
		fieldWorkflow: unavailableStarter("workflows_unavailable"),
	}
	if s.pipelineEngine != nil {
		starters[fieldPipeline] = &triggers.Pipelines{Store: s.store, Engine: s.pipelineEngine}
	}
	if s.workflows != nil {
		starters[fieldWorkflow] = triggers.StarterFunc(s.startWorkflowOfEvent)
	}
	return triggers.NewService(triggers.Config{
		Store: eventTransactions{APIStore: s.store, server: s},
		Match: eventfilter.Eval,
		Signatures: triggers.Signatures{
			Decrypt: func(encrypted []byte) ([]byte, error) {
				if s.encryptor == nil {
					return nil, triggers.ErrSignatureMisconfigured
				}
				return s.encryptor.Decrypt(encrypted)
			},
			Validate: webhook.ValidateSignatureForReplay,
		},
		Starters:    starters,
		AcceptsRuns: s.acceptsRuns,
		Admit: func(ctx context.Context, _ store.DBTX, projectID string) error {
			return s.admitStoredEvent(ctx, projectID)
		},
	})
}

func unavailableStarter(reason string) triggers.Starter {
	return triggers.StarterFunc(func(context.Context, store.DBTX, triggers.Start) (triggers.Started, error) {
		return triggers.Started{}, &triggers.RefusedError{Reason: reason}
	})
}

// acceptsRuns is requireNewRunAllowed for a project, as the one send asks it.
func (s *Server) acceptsRuns(ctx context.Context, scope store.ProjectScope) (bool, error) {
	err := s.requireWritableProject(ctx, scope)
	if errors.Is(err, projects.ErrProjectSuspended) || errors.Is(err, projects.ErrProjectNotFound) {
		return false, nil
	}
	return err == nil, err
}

// startWorkflowOfEvent starts a workflow run under the limits of a trigger of the project.
func (s *Server) startWorkflowOfEvent(ctx context.Context, _ store.DBTX, start triggers.Start) (triggers.Started, error) {
	run, fresh, err := s.workflows.Trigger(ctx, start.Scope, &workflows.TriggerRequest{
		WorkflowID: start.TargetID, Payload: start.Payload, IdempotencyKey: start.Key,
		TriggeredBy: domain.TriggerEvent, CreatedBy: start.CreatedBy,
		Admit: func(ctx context.Context, tx store.DBTX, projectID string) error {
			quota, err := s.quotaCache.Get(ctx, projectID)
			if err != nil {
				return err
			}
			if err := s.triggerAdmission().CheckCostBudget(ctx, projectID, quota); err != nil {
				return err
			}
			return s.triggerAdmission().GuardProject(ctx, tx, projectID, quota)
		},
	})
	if err != nil {
		return triggers.Started{}, err
	}
	return triggers.Started{RunID: run.ID, Existing: !fresh}, nil
}

// targetInEnvironment reports whether the caller's environment covers what an event trigger starts.
func (s *Server) targetInEnvironment(ctx context.Context, targetType, targetID string) (bool, error) {
	if targetType != fieldWorkflow {
		err := s.startTargets().CheckEnvironment(ctx, accessActor(ctx), targetType, targetID)
		if errors.Is(err, access.ErrForbidden) {
			return false, nil
		}
		return err == nil, err
	}
	if s.workflows == nil {
		return false, nil
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return false, err
	}
	_, err = s.workflows.Get(ctx, scope, targetID, "")
	if refusal, ok := errors.AsType[*workflows.Error](err); ok && refusal.Status == http.StatusNotFound {
		return false, nil
	}
	return err == nil, err
}

// handleSendEvents sends one event. A send that answers 5xx left nothing, except the 503 that carries results: its
// event and the targets that worked are stored, and the same event sent again tries only the others.
func (s *Server) handleSendEvents(ctx context.Context, input *SendEventsInput) (*SendEventsOutput, error) {
	req := input.Body
	if req.ProjectID != "" {
		if err := requireNamedProject(ctx, req.ProjectID); err != nil {
			return nil, err
		}
	}
	scope, err := requestProjectScope(cmp.Or(projectIDFromContext(ctx), req.ProjectID))
	if err != nil {
		return nil, err
	}
	if err := validatePayloadSize(req.Payload); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	sender, err := s.eventSender()
	if err != nil {
		return nil, internalError("events are not available", err)
	}
	send := &triggers.SendRequest{
		Source: req.Source, Key: req.Key, KeyPrefix: req.KeyPrefix, After: req.After,
		Payload: req.Payload, DedupeKey: req.DedupeKey,
		Sender: triggers.Sender{
			Identity: senderIdentity(ctx), EnvironmentID: accessActor(ctx).EnvironmentID, Reaches: s.targetInEnvironment,
		},
	}
	if r := requestFromContext(ctx); r != nil {
		send.Header = r.Header.Get
		if send.DedupeKey == "" && req.Source != "" {
			send.DedupeKey = idempotencyKeyFrom(r)
		}
	}
	result, err := sender.Send(ctx, scope, send)
	if err != nil {
		return nil, sendEventError(scope.ProjectID(), err)
	}
	s.auditSentEvent(ctx, send, result)
	body := sentEventResponse(send, result)
	if result.Failed > 0 {
		slog.Warn("event send: a target failed", fieldProjectID, scope.ProjectID(), "event_id", result.EventID,
			wordFailed, result.Failed, "repeat_asked", result.Retry)
	}
	if result.Retry {
		// The event and the targets that worked must outlive the 503.
		commitRequestTxOnServerError(ctx)
		return nil, &rawStatusError{status: http.StatusServiceUnavailable, body: body}
	}
	return &SendEventsOutput{Body: body}, nil
}

func sentEventResponse(req *triggers.SendRequest, result *triggers.SendResult) SendEventsResponse {
	out := SendEventsResponse{
		EventID: result.EventID, Source: req.Source, Key: req.Key, KeyPrefix: req.KeyPrefix, Unreached: result.Unreached > 0,
	}
	if req.Source != "" {
		out.Dispatched = &result.Started
	}
	if result.EventID != "" {
		outcomes := eventOutcomes(result.Outcomes)
		out.Duplicate, out.Results = &result.Duplicate, &outcomes
	}
	if req.KeyPrefix != "" {
		out.Sent, out.HasMore, out.NextAfter = &result.Wakes.Sent, &result.Wakes.More, result.Wakes.Next
	}
	return out
}

// sendEventError answers a send that stored nothing.
func sendEventError(projectID string, err error) error {
	if invalid, ok := errors.AsType[*triggers.InvalidError](err); ok {
		return huma.Error400BadRequest(invalid.Error())
	}
	if answered, ok := errors.AsType[huma.StatusError](err); ok {
		return answered
	}
	switch {
	case errors.Is(err, triggers.ErrSourceNotFound):
		return huma.Error404NotFound("event source not found")
	case errors.Is(err, triggers.ErrSourceDisabled):
		return huma.Error400BadRequest("event source is disabled")
	// The configured header is not named: it would tell a stranger which scheme signs the events.
	case errors.Is(err, triggers.ErrSignatureMissing), errors.Is(err, triggers.ErrSignatureInvalid), errors.Is(err, triggers.ErrSignatureReplayed):
		return huma.Error401Unauthorized(err.Error())
	case errors.Is(err, triggers.ErrSignatureMisconfigured):
		return internalError("signature verification is misconfigured", err)
	case errors.Is(err, triggers.ErrInFlight):
		return triggerRefusal(http.StatusConflict, ErrorCodeConflict, "this event is being sent by another request; retry", "event_in_flight")
	}
	// An event the database refuses would be refused again, so the sender is told what is wrong with it.
	if _, _, refused := store.RefusalOf(err); refused {
		return internalError("failed to store the event", err)
	}
	slog.Error("event send failed, nothing of it is stored", fieldProjectID, projectID, fieldError, err)
	return huma.Error503ServiceUnavailable("failed to send the event; retry")
}

// auditSentEvent writes the entry in the transaction that stores the event, as its last write, so the two stand or
// fall together.
func (s *Server) auditSentEvent(ctx context.Context, req *triggers.SendRequest, result *triggers.SendResult) {
	details := map[string]any{fieldPayloadSize: len(req.Payload)}
	if req.KeyPrefix != "" {
		details["prefix"], details["event_count"], details["more"] = req.KeyPrefix, result.Wakes.Sent, result.Wakes.More
	}
	if req.Key != "" {
		details[fieldEventKey] = req.Key
	}
	switch {
	case req.Source != "":
		details["source_name"], details["dispatched"], details["event_id"] = req.Source, result.Started, result.EventID
		if len(result.Refused) > 0 {
			details["refused_targets"] = refusedTargets(result.Refused)
		}
		s.emitAuditEvent(ctx, domain.AuditActionEventSourceDispatched, "event_source", result.SourceID, details)
	case req.KeyPrefix != "":
		s.emitAuditEvent(ctx, domain.AuditActionEventSentByPrefix, fieldEvent, result.EventID, details)
	default:
		s.emitAuditEvent(ctx, domain.AuditActionEventSent, fieldEvent, result.EventID, details)
	}
}

// refusedTargets are the matching event triggers outside the sender's environment. They go to the audit log only.
func refusedTargets(refused []triggers.RefusedTarget) []map[string]string {
	out := make([]map[string]string, 0, len(refused))
	for _, target := range refused {
		out = append(out, map[string]string{
			fieldSubscriptionID: target.EventTriggerID, fieldTargetType: target.TargetType, fieldTargetID: target.TargetID,
			fieldReason: "environment_denied",
		})
	}
	return out
}

var _ runs.QuotaReader = (*quotaCache)(nil).Get
