package rest

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

const (
	resourceWorkerSigningSecret = "worker_signing_secret"
	// defaultWorkerGraceSecs is a day: a customer has to restart every worker with the new secret.
	defaultWorkerGraceSecs = 24 * 60 * 60
)

// workerSigningSecretStore is what the routes of the worker signing secret need of the store.
type workerSigningSecretStore interface {
	GetWorkerSigningSecretDates(ctx context.Context, scope store.TenantScope) (store.WorkerSigningSecretDates, error)
	RotateWorkerSigningSecret(ctx context.Context, scope store.TenantScope, grace time.Duration) (crypto.Secret, store.WorkerSigningSecretDates, error)
	DeleteWorkerSigningSecret(ctx context.Context, scope store.TenantScope) error
}

var _ workerSigningSecretStore = (*store.Queries)(nil)

// workerSigningSecretAPI is the secret that signs workflow calls to a customer's workers. The one answer that makes it
// shows it: it is in no other answer, and in no log, trace, Record entry or error. A key bound to an environment
// reaches the secret of that environment only.
type workerSigningSecretAPI struct{ s *Server }

func (a workerSigningSecretAPI) register(t *Table) {
	Add(t, Op[workerSigningSecretInput, workerSigningSecretOutput]{
		ID: "get-worker-signing-secret", Method: http.MethodGet, Path: "/v2/settings/worker-signing-secret",
		Summary: "Get the dates of the worker signing secret", Tag: tagWorkers,
		Description: "Says when the secret that signs workflow calls to your workers was made and rotated, never the secret. Without one the answer is 404.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSecretsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.get,
	})

	// The answer holds a secret, so no idempotency key keeps it.
	Add(t, Op[rotateWorkerSigningSecretInput, rotatedWorkerSigningSecretOutput]{
		ID: "rotate-worker-signing-secret", Method: http.MethodPost, Path: "/v2/settings/worker-signing-secret/rotate",
		Summary: "Make or rotate the worker signing secret", Tag: tagWorkers,
		Description: "Makes a new secret for the workflow calls to your workers, and shows it this one time. The first call makes the secret. After a later one, calls are signed with the old secret too until the grace period ends.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSecretsWrite), Limit: PerMinute(secretWriteRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: a.rotate,
	})

	Add(t, Op[workerSigningSecretInput, struct{}]{
		ID: "delete-worker-signing-secret", Method: http.MethodDelete, Path: "/v2/settings/worker-signing-secret",
		Summary: "Delete the worker signing secret", Tag: tagWorkers,
		Description: "Ends the secret, and the one before it, at once. Workflow calls to your workers are not signed from then on.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionSecretsWrite), Limit: PerMinute(secretWriteRateLimit),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.remove,
	})
}

// WorkerSigningSecretDates says when a worker signing secret was made and rotated.
type WorkerSigningSecretDates struct {
	CreatedAt         time.Time  `json:"created_at"`
	RotatedAt         *time.Time `json:"rotated_at" doc:"Null for a secret that was never rotated."`
	PreviousExpiresAt *time.Time `json:"previous_expires_at" doc:"Until then calls are signed with the secret before it too. Null when only one signs."`
}

// RotatedWorkerSigningSecret is a new worker signing secret.
type RotatedWorkerSigningSecret struct {
	WorkerSigningSecretDates

	Secret string `json:"secret" doc:"Shown this one time. Give it to your workers as STRAIT_WORKER_SIGNING_SECRET."`
}

type workerSigningSecretInput struct {
	Environment string `query:"environment" doc:"The environment of the API key your workers connect with, by id, slug or name. Leave it out for workers whose key has no environment. A key bound to an environment always means its own."`
}

type workerSigningSecretOutput struct{ Body WorkerSigningSecretDates }

type rotatedWorkerSigningSecretOutput struct{ Body RotatedWorkerSigningSecret }

// RotateWorkerSigningSecretRequest is the body of a rotation.
type RotateWorkerSigningSecretRequest struct {
	GracePeriodSecs *int `json:"grace_period_secs,omitempty" minimum:"0" maximum:"604800" doc:"How long the old secret still signs. A day when it is left out, seven days at most, and 0 ends it at once."`
}

type rotateWorkerSigningSecretInput struct {
	Environment string `query:"environment" doc:"The environment of the API key your workers connect with, by id, slug or name. Leave it out for workers whose key has no environment. A key bound to an environment always means its own."`
	Body        RotateWorkerSigningSecretRequest
}

func workerSigningSecretDates(dates store.WorkerSigningSecretDates) WorkerSigningSecretDates {
	return WorkerSigningSecretDates{CreatedAt: dates.CreatedAt, RotatedAt: dates.RotatedAt, PreviousExpiresAt: dates.PreviousExpiresAt}
}

// scope is the environment the request names, or that of its key. Without either it is the workers of the project
// whose key has no environment.
func (a workerSigningSecretAPI) scope(ctx context.Context, environment string) (scope store.TenantScope, environmentID string, err error) {
	projectID := projectIDFromContext(ctx)
	if environment == "" {
		scope, err = requestTenantScope(ctx)
		return scope, environmentIDFromContext(ctx), err
	}
	environmentID, err = a.s.resolveSecretEnvironment(ctx, projectID, environment)
	if err != nil {
		return nil, "", err
	}
	// The name comes back as it was sent when the project has no environment.
	if uuid.Validate(environmentID) != nil {
		return nil, "", huma.Error404NotFound("environment not found")
	}
	scope, err = store.NewScope(projectID, environmentID)
	if err != nil {
		return nil, "", huma.Error400BadRequest("project context is required: send X-Project-Id")
	}
	return scope, environmentID, nil
}

func (a workerSigningSecretAPI) entry(action string, scope store.TenantScope, environmentID string, details map[string]any) auditEntry {
	id := scope.ProjectID()
	if environmentID != "" {
		id = environmentID
		details[fieldEnvironmentID] = environmentID
	}
	return auditEntry{action: action, resource: resourceWorkerSigningSecret, id: new(id), details: details}
}

func workerSigningSecretError(err error, doing string) error {
	if errors.Is(err, store.ErrWorkerSigningSecretNotFound) {
		return huma.Error404NotFound("there is no worker signing secret for this environment")
	}
	if errors.Is(err, store.ErrProjectNotFound) {
		return huma.Error404NotFound(messageProjectNotFound)
	}
	return internalError("failed to "+doing+" the worker signing secret", err)
}

func (a workerSigningSecretAPI) get(ctx context.Context, input *workerSigningSecretInput) (*workerSigningSecretOutput, error) {
	scope, _, err := a.scope(ctx, input.Environment)
	if err != nil {
		return nil, err
	}
	secrets, err := areaStoreOf[workerSigningSecretStore](a.s.store)
	if err != nil {
		return nil, err
	}
	dates, err := secrets.GetWorkerSigningSecretDates(ctx, scope)
	if err != nil {
		return nil, workerSigningSecretError(err, "get")
	}
	return &workerSigningSecretOutput{Body: workerSigningSecretDates(dates)}, nil
}

func (a workerSigningSecretAPI) rotate(ctx context.Context, input *rotateWorkerSigningSecretInput) (*rotatedWorkerSigningSecretOutput, error) {
	scope, environmentID, err := a.scope(ctx, input.Environment)
	if err != nil {
		return nil, err
	}
	graceSecs := defaultWorkerGraceSecs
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
	var dates store.WorkerSigningSecretDates
	entry := a.entry(domain.AuditActionWorkerSigningSecretRotated, scope, environmentID, map[string]any{fieldGracePeriodSecs: graceSecs})
	err = writeRecorded(ctx, a.s, entry, func(secrets workerSigningSecretStore) (changed bool, err error) {
		secret, dates, err = secrets.RotateWorkerSigningSecret(ctx, scope, time.Duration(graceSecs)*time.Second)
		return true, err
	})
	if err != nil {
		return nil, workerSigningSecretError(err, "rotate")
	}
	return &rotatedWorkerSigningSecretOutput{Body: RotatedWorkerSigningSecret{
		WorkerSigningSecretDates: workerSigningSecretDates(dates), Secret: string(secret.Reveal()),
	}}, nil
}

func (a workerSigningSecretAPI) remove(ctx context.Context, input *workerSigningSecretInput) (*struct{}, error) {
	scope, environmentID, err := a.scope(ctx, input.Environment)
	if err != nil {
		return nil, err
	}
	entry := a.entry(domain.AuditActionWorkerSigningSecretDeleted, scope, environmentID, map[string]any{})
	err = writeRecorded(ctx, a.s, entry, func(secrets workerSigningSecretStore) (changed bool, err error) {
		return true, secrets.DeleteWorkerSigningSecret(ctx, scope)
	})
	if err != nil {
		return nil, workerSigningSecretError(err, "delete")
	}
	return noBody[struct{}]()
}
