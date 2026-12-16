package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/store"
	"strait/internal/webhook"
)

const (
	signatureAlgorithmHMACSHA256   = "hmac-sha256"
	signatureAlgorithmStripeV1     = "stripe-v1"
	signatureAlgorithmGitHubSHA256 = "github-sha256"
)

const (
	eventSourceSignatureReplayTTL = 5 * time.Minute
	// stripeV1Tolerance is the timestamp tolerance of stripe-v1 in either
	// direction. A signature with a timestamp in the future stays valid for
	// twice that span from when it is first accepted, so its replay claim and
	// inbound dedupe entry must cover both halves.
	stripeV1Tolerance = 5 * time.Minute
	stripeV1ReplayTTL = 2 * stripeV1Tolerance
)

// eventSourceReplayTTL is how long a validated signature's replay claim lives.
// A timestampless signature has no freshness bound of its own, so its claim
// matches the inbound event dedupe window; stripe-v1 covers both the past and
// future halves of its absolute timestamp tolerance.
func eventSourceReplayTTL(algorithm string) time.Duration {
	switch algorithm {
	case signatureAlgorithmHMACSHA256, signatureAlgorithmGitHubSHA256:
		return eventDispatchDedupeWindow
	case signatureAlgorithmStripeV1:
		return stripeV1ReplayTTL
	default:
		return eventSourceSignatureReplayTTL
	}
}

type CreateEventSourceRequest struct {
	ProjectID          string          `json:"project_id" validate:"required"`
	Name               string          `json:"name" validate:"required,max=255"`
	Description        string          `json:"description,omitempty" validate:"max=2000"`
	Schema             json.RawMessage `json:"schema,omitempty"`
	Enabled            *bool           `json:"enabled,omitempty"`
	SignatureHeader    string          `json:"signature_header,omitempty" validate:"omitempty,max=255"`
	SignatureAlgorithm string          `json:"signature_algorithm,omitempty" validate:"omitempty,oneof=hmac-sha256 stripe-v1 github-sha256"`
	SignatureSecret    string          `json:"signature_secret,omitempty"`
}

type UpdateEventSourceRequest struct {
	Name               *string          `json:"name,omitempty" validate:"omitempty,max=255"`
	Description        *string          `json:"description,omitempty" validate:"omitempty,max=2000"`
	Schema             *json.RawMessage `json:"schema,omitempty"`
	Enabled            *bool            `json:"enabled,omitempty"`
	SignatureHeader    *string          `json:"signature_header,omitempty" validate:"omitempty,max=255"`
	SignatureAlgorithm *string          `json:"signature_algorithm,omitempty" validate:"omitempty,oneof=hmac-sha256 stripe-v1 github-sha256"`
	SignatureSecret    *string          `json:"signature_secret,omitempty"`
}

// validateEventSourceSignatureConfig refuses a partial signature setup that
// would fail open or fail with a 500 at dispatch time: all three parts belong
// together, or none does.
func validateEventSourceSignatureConfig(header, algorithm string, hasSecret bool) error {
	if algorithm == "" {
		if header != "" || hasSecret {
			return huma.Error400BadRequest("signature_algorithm is required when signature_header or signature_secret is set")
		}
		return nil
	}
	if header == "" {
		return huma.Error400BadRequest("signature_header is required when signature_algorithm is set")
	}
	if !hasSecret {
		return huma.Error400BadRequest("signature_secret is required when signature_algorithm is set")
	}
	return nil
}

type SubscribeToEventSourceRequest struct {
	TargetType string          `json:"target_type" validate:"required,oneof=job pipeline"`
	TargetID   string          `json:"target_id" validate:"required"`
	FilterExpr json.RawMessage `json:"filter_expr,omitempty"`
	Enabled    *bool           `json:"enabled,omitempty"`
}

type CreateEventSourceInput struct {
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body CreateEventSourceRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

type CreateEventSourceOutput struct {
	Body *domain.EventSource
}

func (s *Server) handleCreateEventSource(ctx context.Context, input *CreateEventSourceInput) (*CreateEventSourceOutput, error) {
	req := input.Body
	if err := validateCreateEventSourceRequest(&req); err != nil {
		return nil, err
	}
	// An event source belongs to the whole project, so only a project-wide key
	// makes, changes or deletes one.
	if err := requireProjectWideScope(ctx, "event sources"); err != nil {
		return nil, err
	}
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if err := validateEventSourceSignatureConfig(req.SignatureHeader, req.SignatureAlgorithm, req.SignatureSecret != ""); err != nil {
		return nil, err
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	src := &domain.EventSource{
		ProjectID: req.ProjectID, Name: req.Name, Description: req.Description,
		Schema: req.Schema, Enabled: enabled,
		SignatureHeader: req.SignatureHeader, SignatureAlgorithm: req.SignatureAlgorithm,
	}
	if req.SignatureSecret != "" {
		if s.encryptor == nil {
			return nil, huma.Error500InternalServerError("signature secret encryption is not configured")
		}
		enc, encErr := s.encryptor.Encrypt([]byte(req.SignatureSecret))
		if encErr != nil {
			return nil, internalError("failed to encrypt signature secret", encErr)
		}
		src.SignatureSecretEnc = enc
	}
	if err := s.eventSourceStore().CreateEventSource(ctx, src); err != nil {
		return nil, internalError("failed to create event source", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventSourceCreated, "event_source", src.ID, map[string]any{
		fieldName:             src.Name,
		"signature_algorithm": src.SignatureAlgorithm,
		fieldEnabled:          src.Enabled,
	})
	return &CreateEventSourceOutput{Body: src}, nil
}

type (
	ListEventSourcesInput  struct{}
	ListEventSourcesOutput struct {
		Body []domain.EventSource
	}
)

func (s *Server) handleListEventSources(ctx context.Context, _ *ListEventSourcesInput) (*ListEventSourcesOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	sources, err := s.eventSourceStore().ListEventSourcesScoped(ctx, scope)
	if err != nil {
		return nil, internalError("failed to list event sources", err)
	}
	return &ListEventSourcesOutput{Body: sources}, nil
}

type GetEventSourceInput struct {
	SourceID string `path:"sourceID"`
}
type GetEventSourceOutput struct {
	Body *domain.EventSource
}

func (s *Server) handleGetEventSource(ctx context.Context, input *GetEventSourceInput) (*GetEventSourceOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	src, err := s.eventSourceStore().GetEventSourceScoped(ctx, scope, input.SourceID)
	if err != nil {
		if errors.Is(err, store.ErrEventSourceNotFound) {
			return nil, huma.Error404NotFound("event source not found")
		}
		return nil, internalError("failed to get event source", err)
	}
	return &GetEventSourceOutput{Body: src}, nil
}

type UpdateEventSourceInput struct {
	SourceID string `path:"sourceID"`
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body UpdateEventSourceRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

func (s *Server) handleUpdateEventSource(ctx context.Context, input *UpdateEventSourceInput) (*struct{}, error) {
	req := input.Body
	if err := validateUpdateEventSourceRequest(&req); err != nil {
		return nil, err
	}
	// An event source belongs to the whole project: every environment's
	// subscriptions fan out from it.
	if err := requireProjectWideScope(ctx, "event sources"); err != nil {
		return nil, err
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if req.SignatureSecret != nil && s.encryptor == nil {
		return nil, huma.Error500InternalServerError("signature secret encryption is not configured")
	}
	patch := eventSourceFieldPatch(req)
	if err := s.validateUpdatedEventSourceSignature(ctx, projectID, input.SourceID, req); err != nil {
		return nil, err
	}
	if req.SignatureSecret != nil {
		if err := s.patchSignatureSecret(patch, *req.SignatureSecret); err != nil {
			return nil, err
		}
	}
	if len(patch) == 0 {
		return nil, huma.Error400BadRequest("no fields to update")
	}
	if err := s.eventSourceStore().UpdateEventSource(ctx, input.SourceID, projectID, patch); err != nil {
		if errors.Is(err, store.ErrEventSourceNotFound) {
			return nil, huma.Error404NotFound("event source not found")
		}
		return nil, internalError("failed to update event source", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventSourceUpdated, "event_source", input.SourceID, map[string]any{
		fieldChangedFields: changedEventSourceFields(patch),
		"secret_changed":   req.SignatureSecret != nil,
	})
	return noBody[struct{}]()
}

// validateUpdatedEventSourceSignature checks the combined signature settings an
// update will leave behind, so a partial change cannot leave a source unverified
// or failing at dispatch.
func (s *Server) validateUpdatedEventSourceSignature(ctx context.Context, projectID, sourceID string, req UpdateEventSourceRequest) error {
	if req.SignatureHeader == nil && req.SignatureAlgorithm == nil && req.SignatureSecret == nil {
		return nil
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	current, err := s.eventSourceStore().GetEventSourceScoped(ctx, scope, sourceID)
	if err != nil {
		if errors.Is(err, store.ErrEventSourceNotFound) {
			return huma.Error404NotFound("event source not found")
		}
		return internalError("failed to get event source", err)
	}
	if current == nil {
		return huma.Error404NotFound("event source not found")
	}
	header, algorithm := current.SignatureHeader, current.SignatureAlgorithm
	if req.SignatureHeader != nil {
		header = *req.SignatureHeader
	}
	if req.SignatureAlgorithm != nil {
		algorithm = *req.SignatureAlgorithm
	}
	hasSecret := len(current.SignatureSecretEnc) > 0
	if req.SignatureSecret != nil {
		hasSecret = *req.SignatureSecret != ""
	}
	return validateEventSourceSignatureConfig(header, algorithm, hasSecret)
}

// eventSourceFieldPatch is the columns the request sets, without the signature
// secret.
func eventSourceFieldPatch(req UpdateEventSourceRequest) map[string]any {
	patch := make(map[string]any)
	if req.Name != nil {
		patch[fieldName] = *req.Name
	}
	if req.Description != nil {
		patch["description"] = *req.Description
	}
	if req.Schema != nil {
		patch["schema"] = *req.Schema
	}
	if req.Enabled != nil {
		patch[fieldEnabled] = *req.Enabled
	}
	if req.SignatureHeader != nil {
		patch["signature_header"] = *req.SignatureHeader
	}
	if req.SignatureAlgorithm != nil {
		patch["signature_algorithm"] = *req.SignatureAlgorithm
	}
	return patch
}

// patchSignatureSecret sets the stored secret to the new one, encrypted. An
// empty secret clears it.
func (s *Server) patchSignatureSecret(patch map[string]any, secret string) error {
	if s.encryptor == nil {
		return huma.Error500InternalServerError("signature secret encryption is not configured")
	}
	if secret == "" {
		patch["signature_secret_enc"] = nil
		return nil
	}
	enc, err := s.encryptor.Encrypt([]byte(secret))
	if err != nil {
		return internalError("failed to encrypt signature secret", err)
	}
	patch["signature_secret_enc"] = enc
	return nil
}

// changedEventSourceFields names the changed columns for the audit event, which
// records the secret separately.
func changedEventSourceFields(patch map[string]any) []string {
	fields := make([]string, 0, len(patch))
	for column := range patch {
		if column != "signature_secret_enc" {
			fields = append(fields, column)
		}
	}
	return fields
}

type DeleteEventSourceInput struct {
	SourceID string `path:"sourceID"`
}

func (s *Server) handleDeleteEventSource(ctx context.Context, input *DeleteEventSourceInput) (*struct{}, error) {
	// An event source belongs to the whole project: every environment's
	// subscriptions fan out from it.
	if err := requireProjectWideScope(ctx, "event sources"); err != nil {
		return nil, err
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if err := s.eventSourceStore().DeleteEventSource(ctx, input.SourceID, projectID); err != nil {
		if errors.Is(err, store.ErrEventSourceNotFound) {
			return nil, huma.Error404NotFound("event source not found")
		}
		return nil, internalError("failed to delete event source", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventSourceDeleted, "event_source", input.SourceID, nil)
	return noBody[struct{}]()
}

type SubscribeToEventSourceInput struct {
	SourceID string `path:"sourceID"`
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body SubscribeToEventSourceRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}
type SubscribeToEventSourceOutput struct {
	Body *domain.EventSubscription
}

func (s *Server) handleSubscribeToEventSource(ctx context.Context, input *SubscribeToEventSourceInput) (*SubscribeToEventSourceOutput, error) {
	req := input.Body
	if err := validateSubscribeToEventSourceRequest(&req); err != nil {
		return nil, err
	}
	if err := eventfilter.Validate(req.FilterExpr); err != nil {
		return nil, huma.Error400BadRequest("filter_expr rejected: " + err.Error())
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	if _, err := s.eventSourceStore().GetEventSourceScoped(ctx, scope, input.SourceID); err != nil {
		if errors.Is(err, store.ErrEventSourceNotFound) {
			return nil, huma.Error404NotFound("event source not found")
		}
		return nil, internalError("failed to get event source", err)
	}
	if err := s.validateEventSubscriptionTarget(ctx, req.TargetType, req.TargetID, projectID); err != nil {
		return nil, err
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	sub := &domain.EventSubscription{
		SourceID: input.SourceID, TargetType: req.TargetType,
		TargetID: req.TargetID, FilterExpr: req.FilterExpr, Enabled: enabled,
		CreatedBy: actorFromContext(ctx),
	}
	if err := s.admitSubscription(ctx, projectID, input.SourceID); err != nil {
		return nil, err
	}
	if err := s.eventSourceStore().CreateEventSubscription(ctx, sub); err != nil {
		return nil, internalError("failed to create event subscription", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventSourceSubscribed, "event_source", input.SourceID, map[string]any{
		fieldSubscriptionID: sub.ID,
		fieldTargetType:     req.TargetType,
		fieldTargetID:       req.TargetID,
		fieldEnabled:        enabled,
	})
	return &SubscribeToEventSourceOutput{Body: sub}, nil
}

//nolint:gocognit,cyclop // The tenant and environment checks of a target stay in one place.
func (s *Server) validateEventSubscriptionTarget(ctx context.Context, targetType, targetID, projectID string) error {
	switch targetType {
	case fieldJob:
		job, err := s.tenantJob(ctx, targetID)
		if err != nil {
			if errors.Is(err, store.ErrJobNotFound) {
				return huma.Error404NotFound("event subscription target not found")
			}
			return internalError("failed to get event subscription target", err)
		}
		if job == nil || job.ProjectID != projectID {
			return huma.Error404NotFound("event subscription target not found")
		}
	case fieldPipeline:
		wf, err := s.tenantPipeline(ctx, targetID)
		if err != nil {
			if errors.Is(err, store.ErrPipelineNotFound) {
				return huma.Error404NotFound("event subscription target not found")
			}
			return internalError("failed to get event subscription target", err)
		}
		if wf == nil || wf.ProjectID != projectID {
			return huma.Error404NotFound("event subscription target not found")
		}
	default:
		return huma.Error400BadRequest("invalid event subscription target type")
	}
	if err := s.startTargets().CheckEnvironment(ctx, accessActor(ctx), targetType, targetID); err != nil {
		return startEnvironmentError(err, "event subscription target not found")
	}
	return nil
}

type ListEventSourceSubscriptionsInput struct {
	SourceID string `path:"sourceID"`
}
type ListEventSourceSubscriptionsOutput struct {
	Body []domain.EventSubscription
}

func (s *Server) handleListEventSourceSubscriptions(ctx context.Context, input *ListEventSourceSubscriptionsInput) (*ListEventSourceSubscriptionsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	if _, err := s.eventSourceStore().GetEventSourceScoped(ctx, scope, input.SourceID); err != nil {
		if errors.Is(err, store.ErrEventSourceNotFound) {
			return nil, huma.Error404NotFound("event source not found")
		}
		return nil, internalError("failed to get event source", err)
	}
	reach, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	subs, err := s.eventSourceStore().ListEventSubscriptionsBySource(ctx, reach, input.SourceID)
	if err != nil {
		return nil, internalError("failed to list subscriptions", err)
	}
	return &ListEventSourceSubscriptionsOutput{Body: subs}, nil
}

type DeleteEventSubscriptionInput struct {
	SourceID string `path:"sourceID"`
	SubID    string `path:"subID"`
}

func (s *Server) handleDeleteEventSubscription(ctx context.Context, input *DeleteEventSubscriptionInput) (*struct{}, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	if _, err := s.eventSourceStore().GetEventSourceScoped(ctx, scope, input.SourceID); err != nil {
		if errors.Is(err, store.ErrEventSourceNotFound) {
			return nil, huma.Error404NotFound("event source not found")
		}
		return nil, internalError("failed to get event source", err)
	}
	reach, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	sub, err := s.eventSourceStore().GetEventSubscription(ctx, reach, input.SubID)
	if err != nil {
		if errors.Is(err, store.ErrEventSubscriptionNotFound) {
			return nil, huma.Error404NotFound("event subscription not found")
		}
		return nil, internalError("failed to get event subscription", err)
	}
	if sub.SourceID != input.SourceID {
		return nil, huma.Error404NotFound("event subscription not found")
	}
	if err := s.requireOwnEventSubscription(ctx, sub); err != nil {
		return nil, err
	}
	if err := s.eventSourceStore().DeleteEventSubscription(ctx, reach, input.SubID); err != nil {
		if errors.Is(err, store.ErrEventSubscriptionNotFound) {
			return nil, huma.Error404NotFound("event subscription not found")
		}
		return nil, internalError("failed to delete event subscription", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionEventSubscriptionDeleted, "event_subscription", input.SubID, map[string]any{
		"source_id":     input.SourceID,
		fieldTargetType: sub.TargetType,
		fieldTargetID:   sub.TargetID,
	})
	return noBody[struct{}]()
}

// requireOwnEventSubscription refuses an environment-bound key a change to a
// subscription of the whole project, which it only reads. A project-level
// pipeline whose every job is in the key's environment counts as its own, as it
// does when the key subscribes it.
func (s *Server) requireOwnEventSubscription(ctx context.Context, sub *domain.EventSubscription) error {
	environmentID := environmentIDFromContext(ctx)
	if environmentID == "" || sub.EnvironmentID == environmentID {
		return nil
	}
	err := s.startTargets().CheckEnvironment(ctx, accessActor(ctx), sub.TargetType, sub.TargetID)
	if errors.Is(err, access.ErrForbidden) {
		return huma.Error403Forbidden("a project-level event subscription requires a project-wide key")
	}
	if err != nil {
		return accessError(err)
	}
	return nil
}

func (s *Server) loadDispatchEventSource(ctx context.Context, req DispatchEventRequest) (*domain.EventSource, error) {
	if err := requireProjectMatch(ctx, req.ProjectID); err != nil {
		return nil, huma.Error404NotFound("event source not found")
	}
	scope, err := requestProjectScope(req.ProjectID)
	if err != nil {
		return nil, err
	}
	source, err := s.eventSourceStore().GetEventSourceByNameScoped(ctx, scope, req.Source)
	if err != nil {
		if errors.Is(err, store.ErrEventSourceNotFound) {
			return nil, huma.Error404NotFound("event source not found")
		}
		// A store failure is not a missing source: answer with a retryable status
		// so the sender keeps the event and tries again.
		slog.Error("event dispatch: event source lookup failed", fieldProjectID, req.ProjectID, fieldError, err)
		return nil, huma.Error503ServiceUnavailable("event source lookup unavailable")
	}
	if !source.Enabled {
		return nil, huma.Error400BadRequest("event source is disabled")
	}
	return source, nil
}

// verifyEventSourceSignature validates the inbound signature and, for replayable
// algorithms, durably claims a replay key. It returns that claimed key (empty
// when no replay guard applies) so the caller can release it if a later dispatch
// step fails.
func (s *Server) verifyEventSourceSignature(ctx context.Context, source *domain.EventSource, payload json.RawMessage) (string, error) {
	if source.SignatureAlgorithm == "" {
		// Fail closed if a header or secret is configured but the algorithm is
		// not: the operator clearly intended signature protection, so silently
		// accepting unverified payloads (the prior behavior) would defeat the
		// origin authentication the signature provides.
		if source.SignatureHeader != "" || len(source.SignatureSecretEnc) > 0 {
			slog.Error("event source has a signature header/secret but no algorithm; refusing unverified payload",
				"source_id", source.ID)
			return "", huma.Error500InternalServerError("signature verification is misconfigured")
		}
		return "", nil
	}
	if source.SignatureHeader == "" || len(source.SignatureSecretEnc) == 0 || s.encryptor == nil {
		slog.Error("event source signature verification is misconfigured",
			"source_id", source.ID,
			"has_header", source.SignatureHeader != "",
			"has_secret", len(source.SignatureSecretEnc) > 0,
			"has_encryptor", s.encryptor != nil,
		)
		return "", huma.Error500InternalServerError("signature verification is not configured")
	}

	r := requestFromContext(ctx)
	if r == nil {
		return "", huma.Error500InternalServerError("internal error")
	}
	sigHeader := r.Header.Get(source.SignatureHeader)
	if sigHeader == "" {
		// Do not echo the configured header name; it identifies the privileged
		// signing scheme to unauthenticated callers.
		return "", huma.Error401Unauthorized("missing signature header")
	}

	secret, err := s.encryptor.Decrypt(source.SignatureSecretEnc)
	if err != nil {
		return "", internalError("signature verification failed", fmt.Errorf("event source %s: %w", source.ID, err))
	}
	replayMaterial, err := webhook.ValidateSignatureForReplay(source.SignatureAlgorithm, string(secret), payload, sigHeader)
	if err != nil {
		slog.Warn("event source signature validation failed", "source_id", source.ID, fieldError, err)
		return "", huma.Error401Unauthorized("signature validation failed")
	}
	return s.claimEventSourceSignatureReplay(ctx, source, replayMaterial)
}

// claimEventSourceSignatureReplay durably claims a replay key for the validated
// signature material and returns it (empty for non-replayable algorithms).
func (s *Server) claimEventSourceSignatureReplay(ctx context.Context, source *domain.EventSource, sigHeader string) (string, error) {
	switch source.SignatureAlgorithm {
	// stripe-v1 carries a timestamp and is accepted within a +/-300s window, so a
	// captured request is replayable until the TTL covers that window; claim a
	// nonce for it too. hmac-sha256/github-sha256 embed no timestamp, so the nonce
	// is the only replay control and is kept for the inbound dedupe window (a
	// signature replayed after that window cannot be distinguished from a fresh
	// one; callers that need a hard freshness bound use stripe-v1).
	case signatureAlgorithmHMACSHA256, signatureAlgorithmGitHubSHA256, signatureAlgorithmStripeV1:
	default:
		return "", nil
	}
	key := eventSourceSignatureReplayKey(source.ID, source.SignatureAlgorithm, sigHeader)
	scope, err := store.NewProjectScope(source.ProjectID)
	if err != nil {
		slog.Error("event source has no project", "source_id", source.ID, fieldError, err)
		return "", huma.Error503ServiceUnavailable("signature replay guard unavailable")
	}
	status, _, _, _, err := s.idempotencyStore().TryAcquireIdempotencyKey(
		store.ContextWithoutTx(ctx),
		scope,
		key,
		"",
		eventSourceReplayTTL(source.SignatureAlgorithm),
	)
	if err != nil {
		slog.Error("event source signature replay guard failed", "source_id", source.ID, fieldError, err)
		return "", huma.Error503ServiceUnavailable("signature replay guard unavailable")
	}
	if status != store.IdempotencyAcquired {
		slog.Warn("event source signature replay rejected", "source_id", source.ID)
		return "", huma.Error401Unauthorized("signature replay rejected")
	}
	return key, nil
}

// releaseEventSourceSignatureReplay deletes a previously claimed replay key so a
// failed dispatch can be retried. Best-effort: on error the short-lived replay
// key simply lingers until its TTL expires.
func (s *Server) releaseEventSourceSignatureReplay(ctx context.Context, projectID, key string) {
	if key == "" {
		return
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		slog.Warn("failed to release event source signature replay key", fieldProjectID, projectID, fieldError, err)
		return
	}
	if _, err := s.idempotencyStore().DeleteIdempotencyKey(store.ContextWithoutTx(ctx), scope, key); err != nil {
		slog.Warn("failed to release event source signature replay key", fieldProjectID, projectID, fieldError, err)
	}
}

func eventSourceSignatureReplayKey(sourceID, algorithm, sigHeader string) string {
	const prefix = "event-source-signature:"
	size := len(prefix) + len(sourceID) + 1 + len(algorithm) + 1 + len(sigHeader)
	var stack [256]byte
	input := stack[:0]
	if size > len(stack) {
		input = make([]byte, 0, size)
	}
	input = append(input, prefix...)
	input = append(input, sourceID...)
	input = append(input, ':')
	input = append(input, algorithm...)
	input = append(input, ':')
	input = append(input, sigHeader...)

	sum := sha256.Sum256(input)
	var out [len(prefix) + sha256.Size*2]byte
	copy(out[:], prefix)
	hex.Encode(out[len(prefix):], sum[:])
	return string(out[:])
}
