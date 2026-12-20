package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

const (
	signatureAlgorithmHMACSHA256   = "hmac-sha256"
	signatureAlgorithmStripeV1     = "stripe-v1"
	signatureAlgorithmGitHubSHA256 = "github-sha256"
)

type CreateEventSourceRequest struct {
	ProjectID          string          `json:"project_id" required:"false" validate:"required" doc:"The project of the caller when it is left out"`
	Name               string          `json:"name" validate:"required,max=255"`
	Description        string          `json:"description,omitempty" validate:"max=2000"`
	Schema             json.RawMessage `json:"schema,omitempty"`
	Enabled            *bool           `json:"enabled,omitempty"`
	SignatureHeader    string          `json:"signature_header,omitempty" validate:"omitempty,max=255"`
	SignatureAlgorithm string          `json:"signature_algorithm,omitempty" validate:"omitempty,oneof=hmac-sha256 stripe-v1 github-sha256"`
	SignatureSecret    string          `json:"signature_secret,omitempty"`
}

type UpdateEventSourceRequest struct {
	Name               *string          `json:"name,omitempty" patch:"set" validate:"omitempty,max=255"`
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
		Body Page[domain.EventSource]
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
	return &ListEventSourcesOutput{Body: wholeList(sources)}, nil
}

type GetEventSourceInput struct {
	SourceID string `path:"event_source_id"`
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
	SourceID string `path:"event_source_id"`
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body UpdateEventSourceRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

func (s *Server) handleUpdateEventSource(ctx context.Context, input *UpdateEventSourceInput) (*GetEventSourceOutput, error) {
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
	return s.handleGetEventSource(ctx, &GetEventSourceInput{SourceID: input.SourceID})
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
	SourceID string `path:"event_source_id"`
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

// validateEventSubscriptionTarget refuses a target that the project does not have or the caller's environment does not
// cover, with the same 404.
func (s *Server) validateEventSubscriptionTarget(ctx context.Context, targetType, targetID, projectID string) error {
	found, err := s.projectHasTarget(ctx, targetType, targetID, projectID)
	if err != nil {
		return err
	}
	if found {
		if found, err = s.targetInEnvironment(ctx, targetType, targetID); err != nil {
			return accessError(err)
		}
	}
	if !found {
		return huma.Error404NotFound(eventTriggerTargetMissing)
	}
	return nil
}

func (s *Server) projectHasTarget(ctx context.Context, targetType, targetID, projectID string) (bool, error) {
	var owner string
	var err error
	switch targetType {
	case fieldJob:
		var job *domain.Job
		if job, err = s.tenantJob(ctx, targetID); err == nil && job != nil {
			owner = job.ProjectID
		}
	case fieldPipeline:
		var pipeline *domain.Pipeline
		if pipeline, err = s.tenantPipeline(ctx, targetID); err == nil && pipeline != nil {
			owner = pipeline.ProjectID
		}
	case fieldWorkflow:
		return s.projectHasWorkflow(ctx, targetID, projectID)
	default:
		return false, huma.Error400BadRequest("invalid event trigger target type")
	}
	if errors.Is(err, store.ErrJobNotFound) || errors.Is(err, store.ErrPipelineNotFound) {
		return false, nil
	}
	if err != nil {
		return false, internalError("failed to get event trigger target", err)
	}
	return owner == projectID, nil
}

func (s *Server) projectHasWorkflow(ctx context.Context, workflowID, projectID string) (bool, error) {
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return false, err
	}
	if s.workflows == nil {
		return false, huma.Error503ServiceUnavailable("workflows are not available")
	}
	_, err = s.workflows.Get(ctx, scope, workflowID, "")
	if refusal, ok := errors.AsType[*workflows.Error](err); ok && refusal.Status == http.StatusNotFound {
		return false, nil
	}
	if err != nil {
		return false, workflowAPIError(err)
	}
	return true, nil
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
	reached, err := s.targetInEnvironment(ctx, sub.TargetType, sub.TargetID)
	if err != nil {
		return accessError(err)
	}
	if !reached {
		return huma.Error403Forbidden("a project-level event trigger requires a project-wide key")
	}
	return nil
}
