package rest

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

const resourceProjectWebhookSecret = "project_webhook_secret"

// projectWebhookSecretStore is what the routes of the project's webhook secret need of the store.
type projectWebhookSecretStore interface {
	GetProjectWebhookSecretDates(ctx context.Context, scope store.ProjectScope) (store.ProjectWebhookSecretDates, error)
	RotateProjectWebhookSecret(ctx context.Context, scope store.ProjectScope, grace time.Duration) (crypto.Secret, store.ProjectWebhookSecretDates, error)
}

var _ projectWebhookSecretStore = (*store.Queries)(nil)

// projectWebhookSecretAPI is the secret that signs the webhooks of jobs and of waits. The one answer that makes it
// shows it: it is in no other answer, and in no log, trace, Record entry or error. It belongs to the whole project, so
// a key bound to one environment is refused.
type projectWebhookSecretAPI struct{ s *Server }

func (a projectWebhookSecretAPI) register(t *Table) {
	Add(t, Op[struct{}, webhookSecretOutput]{
		ID: "get-webhook-secret", Method: http.MethodGet, Path: "/v2/settings/webhook-secret",
		Summary: "Get the dates of the webhook secret", Tag: tagWebhooks,
		Description: "Says when the secret that signs the webhooks of jobs and of waits was made and rotated, never the secret. A project that has made none gets 404.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWebhooksRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.get,
	})

	// The answer holds a secret, so no idempotency key keeps it.
	Add(t, Op[rotateProjectWebhookSecretInput, rotatedWebhookSecretOutput]{
		ID: "rotate-webhook-secret", Method: http.MethodPost, Path: "/v2/settings/webhook-secret/rotate",
		Summary: "Make or rotate the webhook secret", Tag: tagWebhooks,
		Description: "Gives the project a new secret for the webhooks of jobs and of waits, and shows it this one time. The first call makes the secret. After a later one, deliveries are signed with the old secret too until the grace period ends.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWebhooksWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: a.rotate,
	})
}

// WebhookSecretDates says when the webhook secret of a project was made and rotated.
type WebhookSecretDates struct {
	CreatedAt         time.Time  `json:"created_at"`
	RotatedAt         *time.Time `json:"rotated_at" doc:"Null for a secret that was never rotated."`
	PreviousExpiresAt *time.Time `json:"previous_expires_at" doc:"Until then deliveries are signed with the secret before it too. Null when only one signs."`
}

// RotatedWebhookSecret is the new webhook secret of a project.
type RotatedWebhookSecret struct {
	WebhookSecretDates

	Secret string `json:"secret" doc:"Shown this one time."`
}

type webhookSecretOutput struct{ Body WebhookSecretDates }

type rotatedWebhookSecretOutput struct{ Body RotatedWebhookSecret }

// RotateProjectWebhookSecretRequest is the body of a rotation.
type RotateProjectWebhookSecretRequest struct {
	GracePeriodSecs *int `json:"grace_period_secs,omitempty" minimum:"0" maximum:"604800" doc:"How long the old secret still signs. An hour when it is left out, seven days at most, and 0 ends it at once."`
}

type rotateProjectWebhookSecretInput struct {
	Body RotateProjectWebhookSecretRequest
}

func webhookSecretDates(dates store.ProjectWebhookSecretDates) WebhookSecretDates {
	return WebhookSecretDates{CreatedAt: dates.CreatedAt, RotatedAt: dates.RotatedAt, PreviousExpiresAt: dates.PreviousExpiresAt}
}

func (a projectWebhookSecretAPI) get(ctx context.Context, _ *struct{}) (*webhookSecretOutput, error) {
	scope, err := webhookSecretScope(ctx)
	if err != nil {
		return nil, err
	}
	secrets, err := areaStoreOf[projectWebhookSecretStore](a.s.store)
	if err != nil {
		return nil, err
	}
	dates, err := secrets.GetProjectWebhookSecretDates(ctx, scope)
	if errors.Is(err, store.ErrProjectWebhookSecretNotFound) {
		return nil, huma.Error404NotFound("the project has no webhook secret yet")
	}
	if err != nil {
		return nil, internalError("failed to get the webhook secret", err)
	}
	return &webhookSecretOutput{Body: webhookSecretDates(dates)}, nil
}

func (a projectWebhookSecretAPI) rotate(ctx context.Context, input *rotateProjectWebhookSecretInput) (*rotatedWebhookSecretOutput, error) {
	scope, err := webhookSecretScope(ctx)
	if err != nil {
		return nil, err
	}
	graceSecs := defaultGraceSecs
	if input.Body.GracePeriodSecs != nil {
		graceSecs = *input.Body.GracePeriodSecs
	}
	if graceSecs < 0 {
		return nil, huma.Error400BadRequest("grace_period_secs must be >= 0")
	}
	if graceSecs > maxGraceSecs {
		return nil, errGraceTooLong
	}
	var secret crypto.Secret
	defer func() { secret.Destroy() }()
	var dates store.ProjectWebhookSecretDates
	entry := auditEntry{
		action: domain.AuditActionProjectWebhookSecretRotated, resource: resourceProjectWebhookSecret,
		id: new(scope.ProjectID()), details: map[string]any{fieldGracePeriodSecs: graceSecs},
	}
	err = writeRecorded(ctx, a.s, entry, func(secrets projectWebhookSecretStore) (changed bool, err error) {
		secret, dates, err = secrets.RotateProjectWebhookSecret(ctx, scope, time.Duration(graceSecs)*time.Second)
		return true, err
	})
	if errors.Is(err, store.ErrProjectNotFound) {
		return nil, huma.Error404NotFound(messageProjectNotFound)
	}
	if err != nil {
		return nil, internalError("failed to rotate the webhook secret", err)
	}
	return &rotatedWebhookSecretOutput{Body: RotatedWebhookSecret{WebhookSecretDates: webhookSecretDates(dates), Secret: string(secret.Reveal())}}, nil
}

func webhookSecretScope(ctx context.Context) (store.ProjectScope, error) {
	if err := requireProjectWideScope(ctx, "the webhook secret"); err != nil {
		return store.ProjectScope{}, err
	}
	return requestProjectScope(projectIDFromContext(ctx))
}
