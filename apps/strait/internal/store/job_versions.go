package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// jobOfVersionInScope is the clause that holds a job_versions statement to the
// scope: a version belongs to the project and environment of its job. The
// three placeholders are the ones bound to the job id, the project id and the
// environment id.
func jobOfVersionInScope(job, project, environment string) string {
	return `EXISTS (SELECT 1 FROM jobs owner WHERE owner.id = ` + job + ` AND owner.project_id = ` + project + `
		AND (` + environment + `::text = '' OR owner.environment_id = NULLIF(` + environment + `::text, '')::uuid))
		AND ` + liveProject(project)
}

// ListJobVersionsByJob lists the superseded versions of a job of the scope,
// newest first. A job outside the scope has none.
func (q *Queries) ListJobVersionsByJob(ctx context.Context, scope TenantScope, jobID string, limit int, cursor *domain.PageCursor) ([]domain.JobVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobVersionsByJob")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list job versions: %w", err)
	}

	query := `
		SELECT id, job_id, version, version_id, backwards_compatible,
		       name, slug, description, cron, payload_schema,
		       tags, endpoint_url, fallback_endpoint_url, max_attempts, timeout_secs, webhook_url, webhook_secret, run_ttl_secs, created_at
		FROM job_versions
		WHERE job_id = $1 AND ` + jobOfVersionInScope("$1", "$2", "$3")

	args := sqlArgs{jobID, projectID, environmentID}
	query += keysetAfterRank(&args, cursor, "version", "created_at", newestFirst, func(id string) string {
		return "SELECT version FROM job_versions WHERE job_id = $1 AND id = " + id
	})
	query += " ORDER BY version DESC LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list job versions: %w", err)
	}
	defer rows.Close()

	versions := make([]domain.JobVersion, 0, 16)
	for rows.Next() {
		v, err := scanJobVersion(rows)
		if err != nil {
			return nil, fmt.Errorf("list job versions scan: %w", err)
		}
		versions = append(versions, *v)
	}
	return versions, rows.Err()
}

// GetJobAtVersion returns the job configuration as it was at the given version: a superseded
// version from its job_versions row, the current one from the job. It returns
// ErrJobVersionNotFound for a version the job never had.
//
// Note: version_policy, created_by, and updated_by are read from the live jobs
// table since they are not stored per-version in job_versions.
func (q *Queries) GetJobAtVersion(ctx context.Context, jobID string, version int) (*domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobAtVersion")
	defer span.End()

	return q.getJobAtVersion(ctx, jobID, version, "")
}

// GetJobAtVersionScoped is GetJobAtVersion for a job of the project.
func (q *Queries) GetJobAtVersionScoped(ctx context.Context, scope ProjectScope, jobID string, version int) (*domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobAtVersionScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get job at version: %w", err)
	}
	return q.getJobAtVersion(ctx, jobID, version, projectID)
}

// getJobAtVersion reads a job as it was at a version. A projectID holds the job to that project.
//
//nolint:maintidx // One statement that lists every versioned column.
func (q *Queries) getJobAtVersion(ctx context.Context, jobID string, version int, projectID string) (*domain.Job, error) {
	args := sqlArgs{jobID, version}
	query := `
		SELECT jv.job_id, COALESCE(jv.project_id, j.project_id), COALESCE(jv.group_id, j.group_id),
		       jv.name, jv.slug, jv.description, jv.cron, jv.payload_schema,
		       jv.tags, jv.endpoint_url, jv.fallback_endpoint_url, jv.max_attempts, jv.timeout_secs,
		       COALESCE(jv.max_concurrency, j.max_concurrency), COALESCE(jv.run_window_cron, j.run_window_cron),
		       COALESCE(jv.timezone, j.timezone),
		       COALESCE(jv.rate_limit_max, j.rate_limit_max), COALESCE(jv.rate_limit_window_secs, j.rate_limit_window_secs),
		       COALESCE(jv.dedup_window_secs, j.dedup_window_secs),
		       COALESCE(jv.enabled, j.enabled), jv.webhook_url, jv.webhook_secret, jv.run_ttl_secs,
		       COALESCE(jv.retry_strategy, j.retry_strategy), COALESCE(jv.retry_delays_secs, j.retry_delays_secs),
		       COALESCE(jv.environment_id, j.environment_id),
		       jv.version, jv.version_id, j.version_policy, COALESCE(jv.backwards_compatible, j.backwards_compatible),
		       COALESCE(NULLIF(jv.created_by, ''), j.created_by), COALESCE(NULLIF(jv.updated_by, ''), j.updated_by),
		       jv.created_at, j.updated_at,
		       COALESCE(jv.max_concurrency_per_key, j.max_concurrency_per_key),
		       COALESCE(jv.default_run_metadata, j.default_run_metadata),
		       COALESCE(jv.retry_priority_boost, j.retry_priority_boost),
		       COALESCE(jv.dlq_alert_threshold, j.dlq_alert_threshold),
		       COALESCE(jv.queue_depth_alert_threshold, j.queue_depth_alert_threshold),
		       jv.poison_pill_threshold,
		       COALESCE(jv.cron_overlap_policy, j.cron_overlap_policy),
		       COALESCE(jv.result_schema, j.result_schema),
		       jv.debounce_window_secs,
		       jv.batch_window_secs,
		       jv.batch_max_size,
		       jv.dispatch_mode,
		       jv.preferred_regions,
		       jv.queue_name,
		       jv.on_complete_trigger_workflow,
		       jv.on_complete_trigger_job,
		       jv.on_complete_payload_mapping,
		       jv.on_failure_trigger_job,
		       jv.on_failure_trigger_workflow,
		       jv.on_failure_payload_mapping,
		       jv.paused, jv.paused_at, jv.pause_reason,
		       jv.endpoint_signing_secret, jv.version::bigint, jv.retry_policy, jv.run_timeout_secs
		FROM job_versions jv
		JOIN jobs j ON j.id = jv.job_id
		WHERE jv.job_id = $1 AND jv.version = $2 AND jv.version <> j.version`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND j.project_id = " + project + " AND " + liveProject(project)
	}

	job, err := scanJob(q.db.QueryRow(ctx, query, args...))
	if err == nil {
		return job, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("get job at version: %w", err)
	}
	// The current version is read from the job itself, which also carries the
	// changes that make no version, such as a pause.
	if projectID != "" {
		scope, scopeErr := NewProjectScope(projectID)
		if scopeErr != nil {
			return nil, scopeErr
		}
		job, err = q.GetJobScoped(ctx, scope, jobID)
	} else {
		job, err = q.GetJob(ctx, jobID)
	}
	if err != nil {
		return nil, err
	}
	if job.Version != version {
		return nil, ErrJobVersionNotFound
	}
	return job, nil
}

func scanJobVersion(scanner scanTarget) (*domain.JobVersion, error) {
	var v domain.JobVersion
	var versionID *string
	var description, cronStr, webhookURL, webhookSecret *string
	var fallbackEndpointURL *string
	var payloadSchema []byte
	var tagsJSON []byte
	var runTTLSecs *int

	err := scanner.Scan(
		&v.ID, &v.JobID, &v.Version, &versionID, &v.BackwardsCompatible,
		&v.Name, &v.Slug,
		&description, &cronStr, &payloadSchema,
		&tagsJSON, &v.EndpointURL, &fallbackEndpointURL, &v.MaxAttempts, &v.TimeoutSecs,
		&webhookURL, &webhookSecret, &runTTLSecs,
		&v.CreatedAt,
	)
	if err != nil {
		return nil, err
	}
	if versionID != nil {
		v.VersionID = *versionID
	}
	if description != nil {
		v.Description = *description
	}
	if cronStr != nil {
		v.Cron = *cronStr
	}
	if payloadSchema != nil {
		v.PayloadSchema = json.RawMessage(payloadSchema)
	}
	if len(tagsJSON) > 0 {
		tags, unmarshalErr := unmarshalTags(tagsJSON)
		if unmarshalErr != nil {
			return nil, unmarshalErr
		}
		v.Tags = tags
	}
	if fallbackEndpointURL != nil {
		v.FallbackEndpointURL = *fallbackEndpointURL
	}
	if webhookURL != nil {
		v.WebhookURL = *webhookURL
	}
	if webhookSecret != nil {
		v.WebhookSecret = *webhookSecret
	}
	if runTTLSecs != nil {
		v.RunTTLSecs = *runTTLSecs
	}
	return &v, nil
}

// GetJobVersionByVersionID returns one superseded version of a job of the
// scope by its version id.
func (q *Queries) GetJobVersionByVersionID(ctx context.Context, scope TenantScope, jobID, versionID string) (*domain.JobVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobVersionByVersionID")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get job version by version_id: %w", err)
	}
	if _, err := uuid.Parse(versionID); err != nil {
		return nil, ErrJobVersionNotFound
	}

	query := `
		SELECT id, job_id, version, version_id, backwards_compatible,
		       name, slug, description, cron, payload_schema,
		       tags, endpoint_url, fallback_endpoint_url, max_attempts, timeout_secs, webhook_url, webhook_secret, run_ttl_secs, created_at
		FROM job_versions
		WHERE version_id = $1 AND job_id = $2 AND ` + jobOfVersionInScope("$2", "$3", "$4")

	v, err := scanJobVersion(q.db.QueryRow(ctx, query, versionID, jobID, projectID, environmentID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrJobVersionNotFound
		}
		return nil, fmt.Errorf("get job version by version_id: %w", err)
	}
	return v, nil
}
