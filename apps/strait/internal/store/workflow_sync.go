package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/crypto"
	"strait/internal/domain"
)

// The reads and writes of an endpoint sync (POST /v2/endpoints/sync) that a registration does not already do: the
// environment named by its slug, the secret Strait signs the describe call with, the endpoint row of the address the
// sync names, the schedules made by code, and the workflows the endpoint no longer describes.

// GetEnvironmentBySlug returns the environment of the project with this slug, or ErrEnvironmentNotFound. It reads
// every environment of the project, so a caller bound to one environment can tell another one from none.
func (q *Queries) GetEnvironmentBySlug(ctx context.Context, scope ProjectScope, slug string) (*domain.Environment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEnvironmentBySlug")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get environment by slug: %w", err)
	}
	query := `SELECT ` + environmentColumns + ` FROM environments WHERE slug = $1 AND ` + environmentInScope()
	env, err := scanEnvironment(q.db.QueryRow(ctx, query, slug, projectID, ""))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrEnvironmentNotFound
		}
		return nil, fmt.Errorf("get environment by slug: %w", err)
	}
	return env, nil
}

// ReadWorkflowEndpointSecret returns the current signing secret of the workflow endpoint at url in the environment of
// scope, or ErrWorkflowNotFound when Strait has no endpoint there. The caller destroys the secret.
func (q *Queries) ReadWorkflowEndpointSecret(ctx context.Context, scope TenantScope, url string) (crypto.Secret, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadWorkflowEndpointSecret")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return crypto.Secret{}, fmt.Errorf("read workflow endpoint secret: %w", err)
	}
	endpoint, err := q.getWorkflowEndpoint(ctx, projectID, environmentID, url, "")
	if err != nil {
		return crypto.Secret{}, err
	}
	if endpoint.id == "" || endpoint.secret == "" {
		return crypto.Secret{}, ErrWorkflowNotFound
	}
	secret, err := decryptWorkflowSecret(q.secretEncryptionKeyCandidates(), projectID, endpoint.secret)
	if err != nil {
		return crypto.Secret{}, fmt.Errorf("read workflow endpoint secret: %w", err)
	}
	return secret, nil
}

// KeptEndpoint is what KeepWorkflowEndpoint did.
type KeptEndpoint struct {
	Created, Rotated bool
}

// KeepWorkflowEndpoint makes the workflow endpoint at url of the environment of scope sign with secret: it creates the
// endpoint, or rotates its secret, keeping the old one for the overlap, when it signs with another one. A rotation
// needs mayChangeTargets, as in a registration, or it is ErrWorkflowTargetLocked. It joins an open transaction.
func (q *Queries) KeepWorkflowEndpoint(ctx context.Context, scope TenantScope, url string, secret crypto.Secret, mayChangeTargets bool) (KeptEndpoint, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.KeepWorkflowEndpoint")
	defer span.End()

	if secret.Len() == 0 {
		return KeptEndpoint{}, errors.New("keep workflow endpoint: no signing secret")
	}
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return KeptEndpoint{}, fmt.Errorf("keep workflow endpoint: %w", err)
	}
	reg := &WorkflowRegistration{URL: url, SigningSecret: secret, MayChangeTargets: mayChangeTargets}
	var out WorkflowsRegistered
	err = q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		return tq.registerWorkflowEndpoint(ctx, projectID, environmentID, reg, &out)
	})
	if err != nil {
		return KeptEndpoint{}, fmt.Errorf("keep workflow endpoint: %w", err)
	}
	return KeptEndpoint{Created: out.EndpointCreated, Rotated: out.SecretRotated}, nil
}

// ListMissingWorkflows lists, by slug, the workflows of the environment of scope that are not archived and whose slug
// is not in present.
func (q *Queries) ListMissingWorkflows(ctx context.Context, scope TenantScope, present []string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListMissingWorkflows")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list missing workflows: %w", err)
	}
	if present == nil {
		present = []string{}
	}
	args := sqlArgs{projectID, present}
	rows, err := q.db.Query(ctx, `SELECT slug FROM workflows
		WHERE project_id = $1 AND archived_at IS NULL AND NOT (slug = ANY($2::text[]))
		  AND `+exactEnvironment(&args, "environment_id", environmentID)+`
		ORDER BY slug`, args...)
	if err != nil {
		return nil, fmt.Errorf("list missing workflows: %w", err)
	}
	slugs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list missing workflows: %w", err)
	}
	return slugs, nil
}

// ListCodeSchedules lists the schedules made by code (domain.CodeSchedulePrefix) of these targets that the scope
// reaches, by id: whatever locks several schedules locks them in that order (specs/schedule-locks).
func (q *Queries) ListCodeSchedules(ctx context.Context, scope TenantScope, targetIDs []string) ([]domain.Schedule, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListCodeSchedules")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list code schedules: %w", err)
	}
	args := sqlArgs{projectID, targetIDs, domain.CodeSchedulePrefix}
	rows, err := q.db.Query(ctx, `SELECT `+scheduleResourceColumns+` FROM schedules s
		WHERE s.project_id = $1 AND s.target_id = ANY($2::uuid[]) AND starts_with(s.name, $3)
		  AND `+liveProject("$1")+inEnvironment(&args, "s.environment_id", environmentID)+`
		ORDER BY s.id`, args...)
	if err != nil {
		return nil, fmt.Errorf("list code schedules: %w", err)
	}
	schedules, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Schedule, error) {
		schedule, err := scanScheduleResource(row)
		if err != nil {
			return domain.Schedule{}, err
		}
		return *schedule, nil
	})
	if err != nil {
		return nil, fmt.Errorf("list code schedules: %w", err)
	}
	return schedules, nil
}
