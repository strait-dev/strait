package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ProjectConfig is every row of a project that a bundle can name.
type ProjectConfig struct {
	Environments []domain.Environment
	JobGroups    []domain.JobGroup
	Jobs         []domain.Job
	Pipelines    []domain.Pipeline
	// Steps holds the steps of the current version of each pipeline, by pipeline id.
	Steps map[string][]domain.PipelineStep
	// Subscriptions holds inactive ones too. The active ones come first, and then the newest.
	Subscriptions []domain.WebhookSubscription
	// Workflows have only the fields that name them and the code version that new runs start on.
	Workflows []domain.Workflow
}

// ReadProjectConfig reads the configuration of the scope's project as a whole. What points at a row is read
// before that row, so that a change by another caller in between rarely leaves a reference to nothing. A
// caller that has to see one state holds LockProjectConfig.
func (q *Queries) ReadProjectConfig(ctx context.Context, scope ProjectScope) (*ProjectConfig, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadProjectConfig")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("read project configuration: %w", err)
	}
	config := &ProjectConfig{}
	if config.Steps, err = q.listProjectPipelineSteps(ctx, projectID); err != nil {
		return nil, fmt.Errorf("read project configuration: %w", err)
	}
	for _, read := range []func() error{
		func() error { return q.StreamPipelinesScoped(ctx, scope, appendTo(&config.Pipelines)) },
		func() error { return q.StreamJobsScoped(ctx, scope, appendTo(&config.Jobs)) },
		func() error {
			return streamConfig(ctx, q, "stream job groups", `
				SELECT id, project_id, name, slug, description, created_at, updated_at
				FROM job_groups WHERE project_id = $1 AND `+liveProject("$1")+` ORDER BY id`,
				projectID, scanJobGroup, appendTo(&config.JobGroups))
		},
		func() error {
			return streamConfig(ctx, q, "stream workflows", `
				SELECT w.id::text, w.project_id::text, COALESCE(w.environment_id::text, ''), w.slug, w.archived_at,
					COALESCE(v.code_version, '')
				FROM workflows w
				LEFT JOIN workflow_versions v ON v.project_id = w.project_id AND v.id = w.current_version_id
				WHERE w.project_id = $1 AND `+liveProject("$1")+` ORDER BY w.id`,
				projectID, scanWorkflowName, appendTo(&config.Workflows))
		},
		func() error {
			return streamConfig(ctx, q, "stream environments", `
				SELECT `+environmentColumns+`
				FROM environments WHERE project_id = $1 AND `+liveProject("$1")+` ORDER BY created_at, id`,
				projectID, scanEnvironment, appendTo(&config.Environments))
		},
		func() error {
			return streamConfig(ctx, q, "stream webhook subscriptions", webhookSubscriptionSelect+`
				WHERE project_id = $1 AND `+liveProject("$1")+` ORDER BY active DESC, created_at DESC, id DESC`,
				projectID, scanWebhookSubscriptionByID, appendTo(&config.Subscriptions))
		},
	} {
		if err := read(); err != nil {
			return nil, fmt.Errorf("read project configuration: %w", err)
		}
	}
	return config, nil
}

func appendTo[T any](rows *[]T) func(*T) error {
	return func(row *T) error {
		*rows = append(*rows, *row)
		return nil
	}
}

func streamConfig[T any](ctx context.Context, q *Queries, op, query, projectID string, scan func(scanTarget) (*T, error), fn func(*T) error) error {
	rows, err := q.db.Query(ctx, query, projectID)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	return streamRows(rows, op, scan, fn)
}

func scanWorkflowName(row scanTarget) (*domain.Workflow, error) {
	var w domain.Workflow
	if err := row.Scan(&w.ID, &w.ProjectID, &w.EnvironmentID, &w.Slug, &w.ArchivedAt, &w.Current.CodeVersion); err != nil {
		return nil, err
	}
	return &w, nil
}

// listProjectPipelineSteps returns the steps of the current version of each pipeline of a project.
func (q *Queries) listProjectPipelineSteps(ctx context.Context, projectID string) (map[string][]domain.PipelineStep, error) {
	rows, err := q.db.Query(ctx, `
		SELECT w.id::text, v.definition -> 'steps'
		FROM pipelines w
		JOIN pipeline_versions v ON v.pipeline_id = w.id AND v.version = w.version AND v.project_id = w.project_id
		WHERE w.project_id = $1 AND `+liveProject("$1"), projectID)
	if err != nil {
		return nil, fmt.Errorf("list pipeline steps: %w", err)
	}
	steps := map[string][]domain.PipelineStep{}
	var id string
	var list []domain.PipelineStep
	_, err = pgx.ForEachRow(rows, []any{&id, &list}, func() error {
		steps[id] = list
		list = nil
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("list pipeline steps: %w", err)
	}
	return steps, nil
}

// UpdateWebhookSubscription writes the event types of a subscription and whether it is active. The URL and the
// signing secret stay. Two active subscriptions of one URL are ErrWebhookSubscriptionDuplicate.
func (q *Queries) UpdateWebhookSubscription(ctx context.Context, scope ProjectScope, sub *domain.WebhookSubscription) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateWebhookSubscription")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update webhook subscription: %w", err)
	}
	return q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		if sub.Active {
			if err := q.requireRoomToActivate(ctx, projectID, sub.ID); err != nil {
				return fmt.Errorf("update webhook subscription: %w", err)
			}
		}
		tag, err := q.db.Exec(ctx, `
			UPDATE webhook_subscriptions SET event_types = $3, active = $4
			WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"),
			sub.ID, projectID, sub.EventTypes, sub.Active)
		switch {
		case violatesUnique(err, "idx_webhook_subscriptions_url_unique_active"):
			return refusedAs(ErrWebhookSubscriptionDuplicate, err)
		case err != nil:
			return fmt.Errorf("update webhook subscription: %w", err)
		case tag.RowsAffected() == 0:
			return ErrWebhookSubscriptionNotFound
		}
		return nil
	})
}

// SetEnvironmentVariables seals and writes the given variables of an environment and leaves its other ones.
// UpdateEnvironment replaces all of them.
func (q *Queries) SetEnvironmentVariables(ctx context.Context, scope TenantScope, env *domain.Environment, variables map[string]string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetEnvironmentVariables")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("set environment variables: %w", err)
	}
	if err := checkStamp(keyProjectID, env.ProjectID, projectID); err != nil {
		return fmt.Errorf("set environment variables: %w", err)
	}
	named := *env
	named.Variables = variables
	sealed, err := q.sealVariables(ctx, projectID, &named)
	if err != nil {
		return fmt.Errorf("set environment variables: %w", err)
	}
	err = q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		// The row refuses an environment outside the scope before a variable of it changes.
		err := q.db.QueryRow(ctx, `
			UPDATE environments SET updated_at = NOW()
			WHERE id = $1 AND `+environmentInScope()+`
			RETURNING updated_at`, env.ID, projectID, environmentID).Scan(&env.UpdatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrEnvironmentNotFound
		}
		if err != nil {
			return err
		}
		return q.writeVariables(ctx, projectID, env.ID, sealed)
	})
	if err != nil {
		return fmt.Errorf("set environment variables: %w", err)
	}
	return nil
}
