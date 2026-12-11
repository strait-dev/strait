package api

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
	ProjectID  string   `json:"project_id" validate:"required"`
	WebhookURL string   `json:"webhook_url" validate:"required"`
	EventTypes []string `json:"event_types" validate:"required,min=1"`
	Active     *bool    `json:"active,omitempty"`
}

type CreateWebhookSubscriptionInput struct {
	Body CreateWebhookSubscriptionRequest
}

// CreateWebhookSubscriptionResponse wraps the created subscription and returns
// the server-generated signing secret exactly once. Capture signing_secret
// from this response — it is encrypted at rest and never re-served.
type CreateWebhookSubscriptionResponse struct {
	Subscription  *domain.WebhookSubscription `json:"subscription"`
	SigningSecret string                      `json:"signing_secret"`
}

type CreateWebhookSubscriptionOutput struct {
	Body *CreateWebhookSubscriptionResponse
}

const webhookSecretBytes = 32

func (s *Server) handleCreateWebhookSubscription(ctx context.Context, input *CreateWebhookSubscriptionInput) (*CreateWebhookSubscriptionOutput, error) {
	req := input.Body
	if err := requireProjectMatch(ctx, req.ProjectID); err != nil {
		return nil, huma.Error403Forbidden("project_id does not match authenticated project")
	}
	if err := requireProjectWideWebhookAccess(ctx); err != nil {
		return nil, err
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, req.ProjectID, "create_webhook_subscription.project_match", "handleCreateWebhookSubscription", "project", req.ProjectID)
	if err := checkWebhookEventTypes(req.EventTypes); err != nil {
		return nil, err
	}
	requireTLS := s.config != nil && s.config.WebhookRequireTLS
	if err := s.validateURLWithTLS(ctx, req.WebhookURL, requireTLS); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	active := true
	if req.Active != nil {
		active = *req.Active
	}

	// Server-generates the signing secret. Client-supplied values used to be
	// accepted here but were prone to weak inputs (no min length); rotation
	// already produced server-side secrets, so create now matches that path.
	plaintextSecret, storedSecret, err := s.newWebhookSecret("failed to generate signing secret")
	if err != nil {
		return nil, err
	}
	sub := &domain.WebhookSubscription{
		ProjectID:  req.ProjectID,
		WebhookURL: req.WebhookURL,
		EventTypes: req.EventTypes,
		Secret:     storedSecret,
		Active:     active,
	}
	if err := s.createWebhookSubscription(ctx, sub); err != nil {
		return nil, err
	}
	s.emitAuditEvent(ctx, domain.AuditActionWebhookSubscriptionCreated, "webhook_subscription", sub.ID, map[string]any{
		fieldURLHost:  urlHost(req.WebhookURL),
		"event_types": req.EventTypes,
		"active":      active,
	})
	return &CreateWebhookSubscriptionOutput{Body: &CreateWebhookSubscriptionResponse{
		Subscription:  sub,
		SigningSecret: plaintextSecret,
	}}, nil
}

func (s *Server) createWebhookSubscription(ctx context.Context, sub *domain.WebhookSubscription) error {
	if err := s.store.CreateWebhookSubscription(ctx, sub); err != nil {
		if errors.Is(err, store.ErrWebhookSubscriptionDuplicate) {
			return huma.Error409Conflict("a webhook subscription for this URL already exists in this project")
		}
		return internalError("failed to create webhook subscription", err)
	}
	return nil
}

type ListWebhookSubscriptionsInput struct{}

type ListWebhookSubscriptionsOutput struct {
	Body []domain.WebhookSubscription
}

func (s *Server) handleListWebhookSubscriptions(ctx context.Context, _ *ListWebhookSubscriptionsInput) (*ListWebhookSubscriptionsOutput, error) {
	if err := requireProjectWideWebhookAccess(ctx); err != nil {
		return nil, err
	}
	projectID := projectIDFromContext(ctx)
	subs, err := s.store.ListWebhookSubscriptions(ctx, projectID)
	if err != nil {
		return nil, internalError("failed to list webhook subscriptions", err)
	}
	return &ListWebhookSubscriptionsOutput{Body: subs}, nil
}

type DeleteWebhookSubscriptionInput struct {
	ID string `path:"id"`
}

func (s *Server) handleDeleteWebhookSubscription(ctx context.Context, input *DeleteWebhookSubscriptionInput) (*struct{}, error) {
	if input.ID == "" {
		return nil, huma.Error400BadRequest("subscription id is required")
	}
	if err := requireProjectWideWebhookAccess(ctx); err != nil {
		return nil, err
	}

	sub, err := s.tenantWebhookSubscription(ctx, input.ID)
	if err != nil {
		if errors.Is(err, store.ErrWebhookSubscriptionNotFound) {
			return nil, huma.Error404NotFound("webhook subscription not found")
		}
		return nil, internalError("failed to get webhook subscription", err)
	}

	if err := requireProjectMatch(ctx, sub.ProjectID); err != nil {
		return nil, huma.Error404NotFound("webhook subscription not found")
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, sub.ProjectID, "delete_webhook_subscription.project_match", "handleDeleteWebhookSubscription", "webhook_subscription", input.ID)

	scope, err := requestProjectScope(sub.ProjectID)
	if err != nil {
		return nil, err
	}
	err = s.store.DeleteWebhookSubscription(ctx, scope, input.ID)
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
	GracePeriodMinutes int `json:"grace_period_minutes,omitempty"`
}

type RotateWebhookSecretInput struct {
	ID   string `path:"id"`
	Body RotateWebhookSecretRequest
}

// RotateWebhookSecretResponse is the typed body of a secret-rotation response.
// A concrete type (rather than `any`) lets Huma generate an accurate OpenAPI
// schema for the endpoint.
type RotateWebhookSecretResponse struct {
	SubscriptionID     string    `json:"subscription_id"`
	NewSecret          string    `json:"new_secret"`
	GraceExpiresAt     time.Time `json:"grace_expires_at"`
	GracePeriodMinutes int       `json:"grace_period_minutes"`
}

type RotateWebhookSecretOutput struct {
	Body RotateWebhookSecretResponse
}

// maxSecretGraceMinutes is seven days.
const maxSecretGraceMinutes = 10080

func (s *Server) handleRotateWebhookSecret(ctx context.Context, input *RotateWebhookSecretInput) (*RotateWebhookSecretOutput, error) {
	graceMins := input.Body.GracePeriodMinutes
	if graceMins <= 0 {
		graceMins = 60
	}
	if graceMins > maxSecretGraceMinutes {
		return nil, huma.Error400BadRequest("grace_period_minutes must be <= 10080")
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

	graceExpiresAt := time.Now().Add(time.Duration(graceMins) * time.Minute)
	scope, err := requestProjectScope(sub.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.store.RotateWebhookSecret(ctx, scope, input.ID, secretToStore, graceExpiresAt); err != nil {
		if errors.Is(err, store.ErrWebhookSubscriptionNotFound) {
			return nil, huma.Error404NotFound("webhook subscription not found")
		}
		return nil, internalError("failed to rotate webhook secret", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionWebhookSubscriptionRotateSecret, "webhook_subscription", input.ID, map[string]any{
		fieldGraceExpiresAt:    graceExpiresAt,
		"grace_period_minutes": graceMins,
	})

	return &RotateWebhookSecretOutput{Body: RotateWebhookSecretResponse{
		SubscriptionID:     input.ID,
		NewSecret:          newSecret,
		GraceExpiresAt:     graceExpiresAt,
		GracePeriodMinutes: graceMins,
	}}, nil
}

// rotatableWebhookSubscription loads the caller's subscription.
func (s *Server) rotatableWebhookSubscription(ctx context.Context, id string) (*domain.WebhookSubscription, error) {
	sub, err := s.tenantWebhookSubscription(ctx, id)
	if err != nil {
		if errors.Is(err, store.ErrWebhookSubscriptionNotFound) {
			return nil, huma.Error404NotFound("webhook subscription not found")
		}
		return nil, internalError("failed to get webhook subscription", err)
	}
	if err := requireProjectMatch(ctx, sub.ProjectID); err != nil {
		return nil, huma.Error404NotFound("webhook subscription not found")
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

func requireProjectWideWebhookAccess(ctx context.Context) error {
	if environmentIDFromContext(ctx) != "" {
		return huma.Error403Forbidden("webhook subscriptions require a project-wide key")
	}
	return nil
}
