package rest

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// validWebhookEventTypes is the allowed set of event types for webhook subscriptions.
var validWebhookEventTypes = lo.SliceToMap(domain.SubscribableWebhookEventTypes(), func(eventType string) (string, bool) {
	return eventType, true
})

type CreateWebhookSubscriptionRequest struct {
	ProjectID  string   `json:"project_id" required:"false" validate:"required" doc:"The project of the caller when it is left out"`
	WebhookURL string   `json:"webhook_url" validate:"required"`
	EventTypes []string `json:"event_types" validate:"required,min=1"`
	Enabled    *bool    `json:"enabled,omitempty" doc:"true when it is left out."`
	// Kinds and TopLevelOnly narrow the run.* events and no others.
	Kinds        []domain.RunKind `json:"kinds,omitempty" enum:"job,workflow,pipeline" doc:"The kinds of run whose events the subscription gets. Empty, or left out, is every kind"`
	TopLevelOnly bool             `json:"top_level_only,omitempty" doc:"Leaves out the events of runs that another run started"`
}

type CreateWebhookSubscriptionInput struct {
	Body CreateWebhookSubscriptionRequest
}

// CreateWebhookSubscriptionResponse is the new subscription with its signing secret, which no other answer has: it is
// encrypted at rest and never read again.
type CreateWebhookSubscriptionResponse struct {
	WebhookSubscriptionResponse

	SigningSecret string `json:"signing_secret" doc:"Signs every delivery. Keep it now: no other answer has it."`
}

type CreateWebhookSubscriptionOutput struct {
	Body *CreateWebhookSubscriptionResponse
}

const webhookSecretBytes = 32

func (s *Server) handleCreateWebhookSubscription(ctx context.Context, input *CreateWebhookSubscriptionInput) (*CreateWebhookSubscriptionOutput, error) {
	req := input.Body
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if err := requireProjectWideWebhookAccess(ctx); err != nil {
		return nil, err
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, req.ProjectID, "create_webhook_subscription.project_match", "handleCreateWebhookSubscription", "project", req.ProjectID)
	sub, plaintextSecret, err := s.newWebhookSubscription(ctx, req)
	if err != nil {
		return nil, err
	}
	s.emitAuditEvent(ctx, domain.AuditActionWebhookSubscriptionCreated, "webhook_subscription", sub.ID, subscriptionDetails(sub))
	return &CreateWebhookSubscriptionOutput{Body: &CreateWebhookSubscriptionResponse{
		WebhookSubscriptionResponse: *webhookSubscriptionResponse(sub),
		SigningSecret:               plaintextSecret,
	}}, nil
}

func subscriptionDetails(sub *domain.WebhookSubscription) map[string]any {
	return map[string]any{
		fieldURLHost:     urlHost(sub.WebhookURL),
		"event_types":    sub.EventTypes,
		fieldEnabled:     sub.Active,
		"kinds":          sub.Kinds,
		"top_level_only": sub.TopLevelOnly,
	}
}

// newWebhookSubscription validates and stores one subscription with a signing secret of its own. The
// plaintext secret is returned for the one answer that shows it.
func (s *Server) newWebhookSubscription(ctx context.Context, req CreateWebhookSubscriptionRequest) (sub *domain.WebhookSubscription, plaintextSecret string, err error) {
	if err := checkWebhookEventTypes(req.EventTypes); err != nil {
		return nil, "", err
	}
	if err := checkWebhookKinds(req.Kinds); err != nil {
		return nil, "", err
	}
	requireTLS := s.config != nil && s.config.WebhookRequireTLS
	if err := s.validateURLWithTLS(ctx, req.WebhookURL, requireTLS); err != nil {
		return nil, "", huma.Error400BadRequest(err.Error())
	}
	// Server-generates the signing secret. Client-supplied values used to be
	// accepted here but were prone to weak inputs (no min length); rotation
	// already produced server-side secrets, so create now matches that path.
	plaintextSecret, storedSecret, err := s.newWebhookSecret("failed to generate signing secret")
	if err != nil {
		return nil, "", err
	}
	sub = &domain.WebhookSubscription{
		ProjectID:    req.ProjectID,
		WebhookURL:   req.WebhookURL,
		EventTypes:   req.EventTypes,
		Secret:       storedSecret,
		Active:       req.Enabled == nil || *req.Enabled,
		Kinds:        req.Kinds,
		TopLevelOnly: req.TopLevelOnly,
	}
	if err := s.createWebhookSubscription(ctx, sub); err != nil {
		return nil, "", err
	}
	return sub, plaintextSecret, nil
}

func (s *Server) createWebhookSubscription(ctx context.Context, sub *domain.WebhookSubscription) error {
	err := s.changeProjectConfig(ctx, sub.ProjectID, func(ctx context.Context) error {
		return s.webhookSubscriptionStore().CreateWebhookSubscription(ctx, sub)
	})
	if err != nil {
		return webhookSubscriptionWriteError(err, "failed to create webhook subscription")
	}
	return nil
}

func webhookSubscriptionWriteError(err error, failed string) error {
	if errors.Is(err, store.ErrWebhookSubscriptionDuplicate) {
		return huma.Error409Conflict("a webhook subscription for this URL already exists in this project")
	}
	if errors.Is(err, store.ErrWebhookProjectLimitExceeded) {
		return huma.Error409Conflict(fmt.Sprintf("a project can have at most %d active webhook subscriptions", domain.MaxWebhookSubscriptionsPerProject))
	}
	return internalError(failed, err)
}

type ListWebhookSubscriptionsInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

type ListWebhookSubscriptionsOutput struct {
	Body Page[*WebhookSubscriptionResponse]
}

func (s *Server) handleListWebhookSubscriptions(ctx context.Context, input *ListWebhookSubscriptionsInput) (*ListWebhookSubscriptionsOutput, error) {
	if err := requireProjectWideWebhookAccess(ctx); err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	subs, err := s.webhookSubscriptionStore().ListWebhookSubscriptionsPage(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list webhook subscriptions", err)
	}
	return &ListWebhookSubscriptionsOutput{Body: pageOf(subs, limit, webhookSubscriptionResponse, func(sub *domain.WebhookSubscription) string { return rowCursor(sub.CreatedAt, sub.ID) })}, nil
}

type DeleteWebhookSubscriptionInput struct {
	ID string `path:"webhook_subscription_id"`
}

func (s *Server) handleDeleteWebhookSubscription(ctx context.Context, input *DeleteWebhookSubscriptionInput) (*struct{}, error) {
	if input.ID == "" {
		return nil, huma.Error400BadRequest("subscription id is required")
	}
	if err := requireProjectWideWebhookAccess(ctx); err != nil {
		return nil, err
	}

	sub, err := ownedWebhookSubscription(ctx, s.webhookSubscriptionStore(), input.ID)
	if err != nil {
		return nil, err
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, sub.ProjectID, "delete_webhook_subscription.project_match", "handleDeleteWebhookSubscription", "webhook_subscription", input.ID)

	scope, err := requestProjectScope(sub.ProjectID)
	if err != nil {
		return nil, err
	}
	err = s.changeProjectConfig(ctx, sub.ProjectID, func(ctx context.Context) error {
		return s.webhookSubscriptionStore().DeleteWebhookSubscription(ctx, scope, input.ID)
	})
	if err != nil {
		if errors.Is(err, store.ErrWebhookSubscriptionNotFound) {
			return nil, huma.Error404NotFound("webhook subscription not found")
		}
		return nil, internalError("failed to delete webhook subscription", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionWebhookSubscriptionDeleted, "webhook_subscription", input.ID, map[string]any{
		fieldURLHost:  urlHost(sub.WebhookURL),
		"event_types": sub.EventTypes,
	})
	return noBody[struct{}]()
}

type RotateWebhookSecretRequest struct {
	GracePeriodSecs int `json:"grace_period_secs,omitempty" doc:"How long the old secret still signs. An hour when it is left out, seven days at most"`
}

type RotateWebhookSecretInput struct {
	ID   string `path:"webhook_subscription_id"`
	Body RotateWebhookSecretRequest
}

// RotateWebhookSecretResponse is the typed body of a secret-rotation response.
// A concrete type (rather than `any`) lets Huma generate an accurate OpenAPI
// schema for the endpoint.
type RotateWebhookSecretResponse struct {
	SubscriptionID  string    `json:"subscription_id"`
	NewSecret       string    `json:"new_secret"`
	GraceExpiresAt  time.Time `json:"grace_expires_at"`
	GracePeriodSecs int       `json:"grace_period_secs"`
}

type RotateWebhookSecretOutput struct {
	Body RotateWebhookSecretResponse
}

// How long a rotated secret or key still works: when the caller does not say, and at most.
const (
	defaultGraceSecs = 60 * 60
	maxGraceSecs     = 7 * 24 * 60 * 60
)

// errGraceTooLong refuses a grace period over maxGraceSecs.
var errGraceTooLong = huma.Error400BadRequest(fmt.Sprintf("grace_period_secs must be <= %d", maxGraceSecs))

func (s *Server) handleRotateWebhookSecret(ctx context.Context, input *RotateWebhookSecretInput) (*RotateWebhookSecretOutput, error) {
	graceSecs := input.Body.GracePeriodSecs
	if graceSecs <= 0 {
		graceSecs = defaultGraceSecs
	}
	if graceSecs > maxGraceSecs {
		return nil, errGraceTooLong
	}
	if err := requireProjectWideWebhookAccess(ctx); err != nil {
		return nil, err
	}

	sub, err := s.rotatableWebhookSubscription(ctx, input.ID)
	if err != nil {
		return nil, err
	}

	newSecret, secretToStore, err := s.newWebhookSecret("failed to generate secret")
	if err != nil {
		return nil, err
	}

	graceExpiresAt := time.Now().Add(time.Duration(graceSecs) * time.Second)
	scope, err := requestProjectScope(sub.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.webhookSubscriptionStore().RotateWebhookSecret(ctx, scope, input.ID, secretToStore, graceExpiresAt); err != nil {
		if errors.Is(err, store.ErrWebhookSubscriptionNotFound) {
			return nil, huma.Error404NotFound("webhook subscription not found")
		}
		return nil, internalError("failed to rotate webhook secret", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionWebhookSubscriptionRotateSecret, "webhook_subscription", input.ID, map[string]any{
		fieldGraceExpiresAt: graceExpiresAt,
		"grace_period_secs": graceSecs,
	})

	return &RotateWebhookSecretOutput{Body: RotateWebhookSecretResponse{
		SubscriptionID:  input.ID,
		NewSecret:       newSecret,
		GraceExpiresAt:  graceExpiresAt,
		GracePeriodSecs: graceSecs,
	}}, nil
}

// rotatableWebhookSubscription loads the caller's subscription.
func (s *Server) rotatableWebhookSubscription(ctx context.Context, id string) (*domain.WebhookSubscription, error) {
	sub, err := ownedWebhookSubscription(ctx, s.webhookSubscriptionStore(), id)
	if err != nil {
		return nil, err
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, sub.ProjectID, "rotate_webhook_secret.project_match", "handleRotateWebhookSecret", "webhook_subscription", id)
	return sub, nil
}

// newWebhookSecret is a signing secret and the encrypted form that is stored.
func (s *Server) newWebhookSecret(generateFailure string) (plaintext, stored string, err error) {
	b := make([]byte, webhookSecretBytes)
	if _, err := rand.Read(b); err != nil {
		return "", "", internalError(generateFailure, err)
	}
	plaintext = "whsec_" + hex.EncodeToString(b)
	if s.encryptor == nil {
		return "", "", huma.Error500InternalServerError("webhook secret encryption is not configured")
	}
	enc, err := s.encryptor.Encrypt([]byte(plaintext))
	if err != nil {
		return "", "", internalError("failed to encrypt webhook secret", err)
	}
	return plaintext, base64.StdEncoding.EncodeToString(enc), nil
}

func checkWebhookEventTypes(eventTypes []string) error {
	for _, et := range eventTypes {
		if !validWebhookEventTypes[et] {
			return huma.Error400BadRequest(fmt.Sprintf("invalid event type: %q", et))
		}
	}
	return nil
}

func checkWebhookKinds(kinds []domain.RunKind) error {
	for _, kind := range kinds {
		if !kind.Valid() {
			return huma.Error400BadRequest(fmt.Sprintf("invalid kind: %q", kind))
		}
	}
	return nil
}

func requireProjectWideWebhookAccess(ctx context.Context) error {
	if environmentIDFromContext(ctx) != "" {
		return huma.Error403Forbidden("webhook subscriptions require a project-wide key")
	}
	return nil
}
