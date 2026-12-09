package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/dbscan"
	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
)

const defaultJobQueueName = "default"

func (q *Queries) CreateJob(ctx context.Context, job *domain.Job) error {
	q = q.forRecord(ctx, job.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateJob")
	defer span.End()

	if job.ID == "" {
		job.ID = uuid.Must(uuid.NewV7()).String()
	}
	job.Version = 1

	job.VersionID = uuid.Must(uuid.NewV7()).String()
	if job.VersionPolicy == "" {
		job.VersionPolicy = domain.VersionPolicyPin
	}
	if job.ExecutionMode == "" {
		job.ExecutionMode = domain.ExecutionModeHTTP
	}
	if job.CronOverlapPolicy == "" {
		job.CronOverlapPolicy = domain.OverlapPolicyAllow
	}
	if job.Queue == "" {
		job.Queue = defaultJobQueueName
	}

	query := `
		WITH created AS (
		INSERT INTO jobs (
			id, project_id, group_id, name, slug, description, cron, payload_schema,
			tags, endpoint_url, fallback_endpoint_url, max_attempts, timeout_secs, max_concurrency, execution_window_cron, timezone,
			rate_limit_max, rate_limit_window_secs, dedup_window_secs, enabled,
			webhook_url, webhook_secret, run_ttl_secs, retry_strategy, retry_delays_secs, environment_id, version,
			version_id, version_policy, backwards_compatible, created_by, updated_by,
			max_concurrency_per_key, default_run_metadata, retry_priority_boost, dlq_alert_threshold, queue_depth_alert_threshold, poison_pill_threshold, cron_overlap_policy, result_schema,
			debounce_window_secs, batch_window_secs, batch_max_size, execution_mode, preferred_regions, queue_name,
			on_complete_trigger_workflow, on_complete_trigger_job, on_complete_payload_mapping,
			on_failure_trigger_job, on_failure_trigger_workflow, on_failure_payload_mapping,
			paused, paused_at, pause_reason, endpoint_signing_secret, retry_policy, run_timeout_secs
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, 1,
			$27, $28, $29, $30, $31,
			$32, $33::jsonb, $34, $35, $36, $37, $38,
			$39, $40, $41, $42, $43, $44,
			$45, $46, $47, $48, $49, $50,
			$51, $52, $53, $54, $55, $56::jsonb, $57)
			ON CONFLICT DO NOTHING
			RETURNING *
		), versioned AS (
			` + jobVersionRow("created", "uuidv7()") + `
		)
		SELECT created_at, updated_at, version, cache_version FROM created`

	tagsJSON, err := marshalTags(job.Tags)
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}
	retryPolicy, err := marshalRetryPolicy(job.RetryPolicy)
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}

	var runTTL *int
	if job.RunTTLSecs > 0 {
		runTTL = &job.RunTTLSecs
	}

	err = q.db.QueryRow(
		ctx,
		query,
		job.ID,
		job.ProjectID,
		dbscan.NilIfEmptyString(job.GroupID),
		job.Name,
		job.Slug,
		dbscan.NilIfEmptyString(job.Description),
		dbscan.NilIfEmptyString(job.Cron),
		dbscan.NilIfEmptyRawMessage(job.PayloadSchema),
		tagsJSON,
		job.EndpointURL,
		dbscan.NilIfEmptyString(job.FallbackEndpointURL),
		job.MaxAttempts,
		job.TimeoutSecs,
		dbscan.NilIfZeroInt(job.MaxConcurrency),
		dbscan.NilIfEmptyString(job.ExecutionWindowCron),
		dbscan.NilIfEmptyString(job.Timezone),
		dbscan.NilIfZeroInt(job.RateLimitMax),
		dbscan.NilIfZeroInt(job.RateLimitWindowSecs),
		dbscan.NilIfZeroInt(job.DedupWindowSecs),
		job.Enabled,
		dbscan.NilIfEmptyString(job.WebhookURL),
		dbscan.NilIfEmptyString(job.WebhookSecret),
		runTTL,
		dbscan.NilIfEmptyString(job.RetryStrategy),
		dbscan.NilIfEmptyIntSlice(job.RetryDelaysSecs),
		dbscan.NilIfEmptyString(job.EnvironmentID),
		job.VersionID,
		string(job.VersionPolicy),
		job.BackwardsCompatible,
		dbscan.NilIfEmptyString(job.CreatedBy),
		dbscan.NilIfEmptyString(job.UpdatedBy),
		dbscan.NilIfZeroInt(job.MaxConcurrencyPerKey),
		marshalJSONBOrDefault(job.DefaultRunMetadata, "{}"),
		job.RetryPriorityBoost,
		job.DLQAlertThreshold,
		job.QueueDepthAlertThreshold,
		job.PoisonPillThreshold,
		string(job.CronOverlapPolicy),
		dbscan.NilIfEmptyRawMessage(job.ResultSchema),
		job.DebounceWindowSecs,
		job.BatchWindowSecs,
		job.BatchMaxSize,
		string(job.ExecutionMode),
		job.PreferredRegions,
		job.Queue,
		dbscan.NilIfEmptyString(job.OnCompleteTriggerWorkflow),
		dbscan.NilIfEmptyString(job.OnCompleteTriggerJob),
		dbscan.NilIfEmptyRawMessage(job.OnCompletePayloadMapping),
		dbscan.NilIfEmptyString(job.OnFailureTriggerJob),
		dbscan.NilIfEmptyString(job.OnFailureTriggerWorkflow),
		dbscan.NilIfEmptyRawMessage(job.OnFailurePayloadMapping),
		job.Paused,
		job.PausedAt,
		dbscan.NilIfEmptyString(job.PauseReason),
		job.EndpointSigningSecret,
		retryPolicy,
		dbscan.NilIfZeroInt(job.RunTimeoutSecs),
	).Scan(&job.CreatedAt, &job.UpdatedAt, &job.Version, &job.CacheVersion)
	if err != nil {
		// A taken slug (or version id) skips the insert and returns no row. A
		// raised unique violation would abort the request transaction, which the
		// API commits after the 409, so the commit would fail with a 500.
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("job with slug %q already exists: %w", job.Slug, ErrJobSlugConflict)
		}
		return fmt.Errorf("create job: %w", err)
	}

	return nil
}

// CreateJobWithCronScheduleLimit serializes org-wide cron schedule quota
// enforcement with job creation.
func (q *Queries) CreateJobWithCronScheduleLimit(ctx context.Context, job *domain.Job, orgID string, maxSchedules int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateJobWithCronScheduleLimit")
	defer span.End()

	if job.Cron == "" || orgID == "" || maxSchedules < 0 {
		return q.CreateJob(ctx, job)
	}

	if _, ok := TxFromContext(ctx); ok {
		return q.createJobWithCronScheduleLimitLocked(ctx, job, orgID, maxSchedules)
	}
	if _, ok := q.db.(pgx.Tx); ok {
		return q.createJobWithCronScheduleLimitLocked(ctx, job, orgID, maxSchedules)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return q.createJobWithCronScheduleLimitLocked(ctx, job, orgID, maxSchedules)
	}

	return q.withTx(ctx, func(txq *Queries) error {
		return txq.createJobWithCronScheduleLimitLocked(ctx, job, orgID, maxSchedules)
	})
}

func (q *Queries) createJobWithCronScheduleLimitLocked(ctx context.Context, job *domain.Job, orgID string, maxSchedules int) error {
	if err := q.EnforceCronScheduleLimit(ctx, orgID, maxSchedules); err != nil {
		return err
	}
	return q.CreateJob(ctx, job)
}

// jobSelect reads the columns scanJob expects.
const jobSelect = `
		SELECT id, project_id, group_id, name, slug, description, cron, payload_schema,
		       tags, endpoint_url, fallback_endpoint_url, max_attempts, timeout_secs, max_concurrency, execution_window_cron, timezone,
		       rate_limit_max, rate_limit_window_secs, dedup_window_secs,
		       enabled, webhook_url, webhook_secret, run_ttl_secs, retry_strategy, retry_delays_secs, environment_id, version, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at,
		       max_concurrency_per_key, default_run_metadata, retry_priority_boost, dlq_alert_threshold, queue_depth_alert_threshold, poison_pill_threshold, cron_overlap_policy, result_schema, debounce_window_secs, batch_window_secs, batch_max_size, execution_mode, preferred_regions, queue_name, on_complete_trigger_workflow, on_complete_trigger_job, on_complete_payload_mapping, on_failure_trigger_job, on_failure_trigger_workflow, on_failure_payload_mapping,
			       paused, paused_at, pause_reason, endpoint_signing_secret, cache_version, retry_policy, run_timeout_secs
		FROM jobs`

func (q *Queries) GetJob(ctx context.Context, id string) (*domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJob")
	defer span.End()

	query := jobSelect + `
		WHERE id = $1`

	job, err := scanJob(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrJobNotFound
		}
		return nil, fmt.Errorf("get job: %w", err)
	}

	return job, nil
}

// GetJobsByIDs returns the jobs that exist among ids, keyed by ID, across every
// project. An empty or unknown ID has no entry.
func (q *Queries) GetJobsByIDs(ctx context.Context, system SystemScope, ids []string) (map[string]*domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobsByIDs")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("get jobs by ids: %w", err)
	}
	ids = lo.Compact(lo.Uniq(ids))
	jobs := make(map[string]*domain.Job, len(ids))
	if len(ids) == 0 {
		return jobs, nil
	}
	rows, err := q.db.Query(ctx, jobSelect+`
		WHERE id = ANY($1::uuid[])`, ids)
	if err != nil {
		return nil, fmt.Errorf("get jobs by ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("get jobs by ids: %w", err)
		}
		jobs[job.ID] = job
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get jobs by ids: %w", err)
	}
	return jobs, nil
}

// GetJobBySlug returns the job of the scope that has this slug.
func (q *Queries) GetJobBySlug(ctx context.Context, scope TenantScope, slug string) (*domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobBySlug")
	defer span.End()

	projectID, environmentID, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("get job by slug: %w", err)
	}

	query := `
		SELECT id, project_id, group_id, name, slug, description, cron, payload_schema,
		       tags, endpoint_url, fallback_endpoint_url, max_attempts, timeout_secs, max_concurrency, execution_window_cron, timezone,
		       rate_limit_max, rate_limit_window_secs, dedup_window_secs,
		       enabled, webhook_url, webhook_secret, run_ttl_secs, retry_strategy, retry_delays_secs, environment_id, version, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at,
		       max_concurrency_per_key, default_run_metadata, retry_priority_boost, dlq_alert_threshold, queue_depth_alert_threshold, poison_pill_threshold, cron_overlap_policy, result_schema, debounce_window_secs, batch_window_secs, batch_max_size, execution_mode, preferred_regions, queue_name, on_complete_trigger_workflow, on_complete_trigger_job, on_complete_payload_mapping, on_failure_trigger_job, on_failure_trigger_workflow, on_failure_payload_mapping,
			       paused, paused_at, pause_reason, endpoint_signing_secret, cache_version, retry_policy, run_timeout_secs
		FROM jobs
		WHERE project_id = $1 AND slug = $2
		  AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
		  AND ` + liveProject("$1")

	job, err := scanJob(q.db.QueryRow(ctx, query, projectID, slug, environmentID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrJobNotFound
		}
		return nil, fmt.Errorf("get job by slug: %w", err)
	}

	return job, nil
}

// ListJobs lists the jobs of the scope, newest first.
func (q *Queries) ListJobs(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobs")
	defer span.End()

	projectID, environmentID, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}

	query := `
		SELECT id, project_id, group_id, name, slug, description, cron, payload_schema,
		       tags, endpoint_url, fallback_endpoint_url, max_attempts, timeout_secs, max_concurrency, execution_window_cron, timezone,
		       rate_limit_max, rate_limit_window_secs, dedup_window_secs,
		       enabled, webhook_url, webhook_secret, run_ttl_secs, retry_strategy, retry_delays_secs, environment_id, version, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at,
		       max_concurrency_per_key, default_run_metadata, retry_priority_boost, dlq_alert_threshold, queue_depth_alert_threshold, poison_pill_threshold, cron_overlap_policy, result_schema, debounce_window_secs, batch_window_secs, batch_max_size, execution_mode, preferred_regions, queue_name, on_complete_trigger_workflow, on_complete_trigger_job, on_complete_payload_mapping, on_failure_trigger_job, on_failure_trigger_workflow, on_failure_payload_mapping,
			       paused, paused_at, pause_reason, endpoint_signing_secret, cache_version, retry_policy, run_timeout_secs
		FROM jobs
		WHERE project_id = $1
		  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)
		  AND ` + liveProject("$1")

	args := sqlArgs{projectID, environmentID}

	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	jobs := make([]domain.Job, 0, limit)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("list jobs scan: %w", err)
		}
		jobs = append(jobs, *job)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list jobs rows: %w", err)
	}

	return jobs, nil
}

// UpdateJob writes the job of the scope that has the version job was read at.
// A scope bound to an environment cannot move the job out of it. It returns
// ErrJobVersionConflict when the scope has no such job at that version.
func (q *Queries) UpdateJob(ctx context.Context, scope TenantScope, job *domain.Job) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateJob")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update job: %w", err)
	}
	if environmentID != "" && job.EnvironmentID != environmentID {
		return q.refusedJobUpdate(ctx, projectID, environmentID, job.ID,
			fmt.Errorf("update job environment_id: %w", ErrScopeMismatch))
	}

	newVersionID := uuid.Must(uuid.NewV7()).String()
	if job.Queue == "" {
		job.Queue = defaultJobQueueName
	}

	query := `
		WITH current_job AS (
			SELECT *
			FROM jobs
			WHERE id = $25 AND version = $51 AND project_id = $55
			  AND ($56::text = '' OR environment_id = NULLIF($56::text, '')::uuid)
			  AND ` + liveProject("$55") + `
			FOR UPDATE
		), superseded AS (
			` + jobVersionRow("current_job", "uuidv7()") + `
		), updated AS (
		UPDATE jobs AS j
		SET group_id = $1,
		    name = $2,
		    slug = $3,
		    description = $4,
		    cron = $5,
		    payload_schema = $6,
		    tags = $7::jsonb,
		    endpoint_url = $8,
		    fallback_endpoint_url = $9,
		    max_attempts = $10,
		    timeout_secs = $11,
		    max_concurrency = $12,
		    execution_window_cron = $13,
		    timezone = $14,
		    rate_limit_max = $15,
		    rate_limit_window_secs = $16,
		    dedup_window_secs = $17,
		    enabled = $18,
		    webhook_url = $19,
		    webhook_secret = $20,
		    run_ttl_secs = $21,
		    retry_strategy = $22,
		    retry_delays_secs = $23,
		    environment_id = $24,
		    version = j.version + 1,
		    version_id = $26,
		    updated_by = $27,
		    version_policy = $28,
		    backwards_compatible = $30,
		    max_concurrency_per_key = $31,
		    default_run_metadata = $32::jsonb,
		    retry_priority_boost = $33,
		    dlq_alert_threshold = $34,
		    queue_depth_alert_threshold = $35,
		    poison_pill_threshold = $36,
		    cron_overlap_policy = $37,
		    result_schema = $38,
		    debounce_window_secs = $39,
		    batch_window_secs = $40,
		    batch_max_size = $41,
		    execution_mode = $42,
		    preferred_regions = $43,
		    queue_name = $44,
		    on_complete_trigger_workflow = $45,
		    on_complete_trigger_job = $46,
		    on_complete_payload_mapping = $47,
		    on_failure_trigger_job = $48,
		    on_failure_trigger_workflow = $49,
		    on_failure_payload_mapping = $50,
		    endpoint_signing_secret = $52,
		    retry_policy = $53::jsonb,
		    run_timeout_secs = $54,
		    updated_at = NOW()
		FROM current_job
		WHERE j.id = current_job.id
		RETURNING j.*
		), versioned AS (
			` + jobVersionRow("updated", "$29::uuid") + `
		)
		SELECT updated_at, version, version_id, cache_version FROM updated`

	tagsJSON, err := marshalTags(job.Tags)
	if err != nil {
		return fmt.Errorf("update job: %w", err)
	}
	retryPolicy, err := marshalRetryPolicy(job.RetryPolicy)
	if err != nil {
		return fmt.Errorf("update job: %w", err)
	}

	var runTTL *int
	if job.RunTTLSecs > 0 {
		runTTL = &job.RunTTLSecs
	}

	err = q.db.QueryRow(
		ctx,
		query,
		dbscan.NilIfEmptyString(job.GroupID),
		job.Name,
		job.Slug,
		dbscan.NilIfEmptyString(job.Description),
		dbscan.NilIfEmptyString(job.Cron),
		dbscan.NilIfEmptyRawMessage(job.PayloadSchema),
		tagsJSON,
		job.EndpointURL,
		dbscan.NilIfEmptyString(job.FallbackEndpointURL),
		job.MaxAttempts,
		job.TimeoutSecs,
		dbscan.NilIfZeroInt(job.MaxConcurrency),
		dbscan.NilIfEmptyString(job.ExecutionWindowCron),
		dbscan.NilIfEmptyString(job.Timezone),
		dbscan.NilIfZeroInt(job.RateLimitMax),
		dbscan.NilIfZeroInt(job.RateLimitWindowSecs),
		dbscan.NilIfZeroInt(job.DedupWindowSecs),
		job.Enabled,
		dbscan.NilIfEmptyString(job.WebhookURL),
		dbscan.NilIfEmptyString(job.WebhookSecret),
		runTTL,
		dbscan.NilIfEmptyString(job.RetryStrategy),
		dbscan.NilIfEmptyIntSlice(job.RetryDelaysSecs),
		dbscan.NilIfEmptyString(job.EnvironmentID),
		job.ID,
		newVersionID,
		dbscan.NilIfEmptyString(job.UpdatedBy),
		string(job.VersionPolicy),
		uuid.Must(uuid.NewV7()).String(),
		job.BackwardsCompatible,
		dbscan.NilIfZeroInt(job.MaxConcurrencyPerKey),
		marshalJSONBOrDefault(job.DefaultRunMetadata, "{}"),
		job.RetryPriorityBoost,
		job.DLQAlertThreshold,
		job.QueueDepthAlertThreshold,
		job.PoisonPillThreshold,
		string(job.CronOverlapPolicy),
		dbscan.NilIfEmptyRawMessage(job.ResultSchema),
		job.DebounceWindowSecs,
		job.BatchWindowSecs,
		job.BatchMaxSize,
		string(job.ExecutionMode),
		job.PreferredRegions,
		job.Queue,
		dbscan.NilIfEmptyString(job.OnCompleteTriggerWorkflow),
		dbscan.NilIfEmptyString(job.OnCompleteTriggerJob),
		dbscan.NilIfEmptyRawMessage(job.OnCompletePayloadMapping),
		dbscan.NilIfEmptyString(job.OnFailureTriggerJob),
		dbscan.NilIfEmptyString(job.OnFailureTriggerWorkflow),
		dbscan.NilIfEmptyRawMessage(job.OnFailurePayloadMapping),
		job.Version,
		job.EndpointSigningSecret,
		retryPolicy,
		dbscan.NilIfZeroInt(job.RunTimeoutSecs),
		projectID,
		environmentID,
	).Scan(&job.UpdatedAt, &job.Version, &job.VersionID, &job.CacheVersion)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return q.refusedJobUpdate(ctx, projectID, environmentID, job.ID, ErrJobVersionConflict)
		}
		return fmt.Errorf("update job: %w", err)
	}

	return nil
}

// refusedJobUpdate answers ErrJobNotFound for a job outside the scope and
// inScope for one in it. It runs only after an update was refused.
func (q *Queries) refusedJobUpdate(ctx context.Context, projectID, environmentID, id string, inScope error) error {
	var found int
	err := q.db.QueryRow(ctx, `SELECT 1 FROM jobs WHERE id = $1 AND project_id = $2
		AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
		AND `+liveProject("$2"), id, projectID, environmentID).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrJobNotFound
	}
	if err != nil {
		return fmt.Errorf("update job: %w", err)
	}
	return inScope
}

// UpdateJobWithCronScheduleLimit serializes org-wide cron schedule quota
// enforcement with a job update that adds a cron expression.
func (q *Queries) UpdateJobWithCronScheduleLimit(ctx context.Context, scope TenantScope, job *domain.Job, orgID string, maxSchedules int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateJobWithCronScheduleLimit")
	defer span.End()

	if job.Cron == "" || orgID == "" || maxSchedules < 0 {
		return q.UpdateJob(ctx, scope, job)
	}

	if _, ok := TxFromContext(ctx); ok {
		return q.updateJobWithCronScheduleLimitLocked(ctx, scope, job, orgID, maxSchedules)
	}
	if _, ok := q.db.(pgx.Tx); ok {
		return q.updateJobWithCronScheduleLimitLocked(ctx, scope, job, orgID, maxSchedules)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return q.updateJobWithCronScheduleLimitLocked(ctx, scope, job, orgID, maxSchedules)
	}

	return q.withTx(ctx, func(txq *Queries) error {
		return txq.updateJobWithCronScheduleLimitLocked(ctx, scope, job, orgID, maxSchedules)
	})
}

func (q *Queries) updateJobWithCronScheduleLimitLocked(ctx context.Context, scope TenantScope, job *domain.Job, orgID string, maxSchedules int) error {
	if err := q.EnforceCronScheduleLimit(ctx, orgID, maxSchedules); err != nil {
		return err
	}
	return q.UpdateJob(ctx, scope, job)
}

// ErrJobVersionConflict is returned when an UpdateJob call fails because the
// job was modified concurrently (optimistic locking via version column).
var ErrJobVersionConflict = errors.New("job version conflict")

// ErrJobVersionNotFound is returned when a job has no such version. It is also an
// ErrJobNotFound: what the caller named does not exist.
var ErrJobVersionNotFound = fmt.Errorf("job version not found: %w", ErrJobNotFound)

// ErrJobHasActiveRuns is returned when attempting to delete a job that has
// queued, dequeued, or executing runs.
var ErrJobHasActiveRuns = errors.New("job has active runs")

// DeleteJob removes a job of the scope with its finished runs and versions.
func (q *Queries) DeleteJob(ctx context.Context, scope TenantScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteJob")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete job: %w", err)
	}

	// If the underlying connection supports transactions, wrap the whole
	// delete in one so a crash mid-way doesn't leave orphaned data.
	if _, ok := q.db.(TxBeginner); ok {
		return q.withTx(ctx, func(tx *Queries) error {
			return tx.deleteJobTx(ctx, projectID, environmentID, id)
		})
	}
	// Already inside a transaction — execute directly.
	return q.deleteJobTx(ctx, projectID, environmentID, id)
}

// deleteJobTx deletes a job inside the caller's transaction. The locking read
// is what holds the delete to the tenant: every later statement is keyed by the
// id it matched.
func (q *Queries) deleteJobTx(ctx context.Context, projectID, environmentID, id string) error {
	// Lock the job row first to prevent concurrent enqueues while we check and delete.
	var exists bool
	err := q.db.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM jobs
			WHERE id = $1 AND project_id = $2
			  AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
			  AND `+liveProject("$2")+`
			FOR UPDATE)`, id, projectID, environmentID).Scan(&exists)
	if err != nil {
		return fmt.Errorf("delete job lock: %w", err)
	}
	if !exists {
		return ErrJobNotFound
	}

	// Now check for active runs under the job-row lock.
	var activeCount int
	err = q.db.QueryRow(ctx,
		`SELECT COUNT(*)
		 FROM runs jr
		 WHERE jr.definition_id = $1
		   AND jr.state IN `+runUnfinishedStates,
		id,
	).Scan(&activeCount)
	if err != nil {
		return fmt.Errorf("delete job check active runs: %w", err)
	}
	if activeCount > 0 {
		return ErrJobHasActiveRuns
	}

	// Delete related data before removing the job (FK constraints).
	var deletedRuns int64
	deleteRuns := runDeleteSQL(`SELECT id FROM runs WHERE definition_id = $1 ORDER BY id FOR UPDATE`)
	if err := q.db.QueryRow(ctx, deleteRuns, id).Scan(&deletedRuns); err != nil {
		return fmt.Errorf("delete job runs: %w", err)
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM job_versions WHERE job_id = $1`, id); err != nil {
		return fmt.Errorf("delete job versions: %w", err)
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM job_dependencies WHERE job_id = $1 OR depends_on_job_id = $1`, id); err != nil {
		return fmt.Errorf("delete job dependencies: %w", err)
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM job_memory WHERE job_id = $1`, id); err != nil {
		return fmt.Errorf("delete job memory: %w", err)
	}

	tag, err := q.db.Exec(ctx, `DELETE FROM jobs WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotFound
	}

	return nil
}

func (q *Queries) BatchUpdateJobsEnabled(ctx context.Context, scope TenantScope, ids []string, enabled bool) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BatchUpdateJobsEnabled")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("batch update jobs enabled: %w", err)
	}
	if len(ids) == 0 {
		return 0, nil
	}

	tag, err := q.db.Exec(ctx, `
		UPDATE jobs SET enabled = $1, updated_at = NOW()
		WHERE id = ANY($2) AND project_id = $3
		  AND ($4::text = '' OR environment_id = NULLIF($4::text, '')::uuid)
		  AND `+liveProject("$3"), enabled, ids, projectID, environmentID)
	if err != nil {
		return 0, fmt.Errorf("batch update jobs enabled: %w", err)
	}

	return tag.RowsAffected(), nil
}

// cronJobColumns are the columns of a job as the schedule leader reads it: a
// job without a time zone of its own takes the project's.
const cronJobColumns = `id, project_id, group_id, name, slug, description, cron, payload_schema,
		       tags, endpoint_url, fallback_endpoint_url, max_attempts, timeout_secs, max_concurrency, execution_window_cron,
		       COALESCE(NULLIF(timezone, ''), (SELECT s.timezone FROM project_settings s WHERE s.project_id = jobs.project_id)),
		       rate_limit_max, rate_limit_window_secs, dedup_window_secs,
		       enabled, webhook_url, webhook_secret, run_ttl_secs, retry_strategy, retry_delays_secs, environment_id, version, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at,
		       max_concurrency_per_key, default_run_metadata, retry_priority_boost, dlq_alert_threshold, queue_depth_alert_threshold, poison_pill_threshold, cron_overlap_policy, result_schema, debounce_window_secs, batch_window_secs, batch_max_size, execution_mode, preferred_regions, queue_name, on_complete_trigger_workflow, on_complete_trigger_job, on_complete_payload_mapping, on_failure_trigger_job, on_failure_trigger_workflow, on_failure_payload_mapping,
			       paused, paused_at, pause_reason, endpoint_signing_secret, cache_version, retry_policy, run_timeout_secs`

// ListCronJobs returns the job schedules that may fire. The timezone of a job
// with none of its own is the project's.
func (q *Queries) ListCronJobs(ctx context.Context, system SystemScope) ([]domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListCronJobs")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list cron jobs: %w", err)
	}

	jobs, err := q.queryCronJobs(ctx, "list cron jobs", `
		SELECT `+cronJobColumns+`
		FROM jobs
		WHERE enabled = TRUE AND NOT paused AND cron IS NOT NULL AND cron <> ''
		  AND NOT EXISTS (
		    SELECT 1 FROM projects p
		    WHERE p.id = jobs.project_id AND (p.deleted_at IS NOT NULL OR p.suspended_at IS NOT NULL)
		  )
		ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	return jobs, nil
}

// queryCronJobs runs a query of the schedule columns. op names the caller in errors.
func (q *Queries) queryCronJobs(ctx context.Context, op, query string, args ...any) ([]domain.Job, error) {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	defer rows.Close()

	jobs := make([]domain.Job, 0, 8)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("%s scan: %w", op, err)
		}
		jobs = append(jobs, *job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s rows: %w", op, err)
	}
	return jobs, nil
}

const (
	countProjectQueuedRunsSQL = `
		SELECT COUNT(*)
		FROM runs jr
		WHERE jr.project_id = $1
		  AND jr.state IN ('queued', 'scheduled')`
	countProjectActiveRunsSQL = `
		SELECT COUNT(*)
		FROM runs jr
		WHERE jr.project_id = $1
		  AND jr.state = 'running'`
)

func (q *Queries) CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountProjectQueuedRuns")
	defer span.End()

	var count int
	if err := q.db.QueryRow(ctx, countProjectQueuedRunsSQL, projectID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count project queued runs: %w", err)
	}

	return count, nil
}

func (q *Queries) CountProjectActiveRuns(ctx context.Context, projectID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountProjectActiveRuns")
	defer span.End()

	var count int
	if err := q.db.QueryRow(ctx, countProjectActiveRunsSQL, projectID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count project active runs: %w", err)
	}

	return count, nil
}

// CountProjectAdmissionRuns returns the project's queued and scheduled runs and
// its running runs in one statement, for an admission that checks both quotas.
func (q *Queries) CountProjectAdmissionRuns(ctx context.Context, projectID string) (queued, executing int, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountProjectAdmissionRuns")
	defer span.End()

	query := `
		SELECT COUNT(*) FILTER (WHERE jr.state IN ('queued', 'scheduled')),
		       COUNT(*) FILTER (WHERE jr.state = 'running')
		FROM runs jr
		WHERE jr.project_id = $1
		  AND jr.state IN ('queued', 'scheduled', 'running')`

	if err := q.db.QueryRow(ctx, query, projectID).Scan(&queued, &executing); err != nil {
		return 0, 0, fmt.Errorf("count project admission runs: %w", err)
	}
	return queued, executing, nil
}

// CountExecutingRunsByOrg counts runs in executing status across all projects in an org.
func (q *Queries) CountExecutingRunsByOrg(ctx context.Context, orgID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountExecutingRunsByOrg")
	defer span.End()

	query := `
		SELECT COUNT(*)
		FROM runs jr
		WHERE jr.project_id IN (SELECT id FROM projects WHERE org_id = org_id_of($1))
		  AND jr.state = 'running'`

	var count int
	if err := q.db.QueryRow(ctx, query, orgID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count executing runs by org: %w", err)
	}

	return count, nil
}

// BulkCountExecutingRunsByOrg counts executing runs for multiple orgs in a single
// query, returning a map of orgID -> count.
func (q *Queries) BulkCountExecutingRunsByOrg(ctx context.Context, orgIDs []string) (map[string]int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BulkCountExecutingRunsByOrg")
	defer span.End()

	if len(orgIDs) == 0 {
		return map[string]int{}, nil
	}

	rows, err := q.db.Query(ctx, `
		SELECT org_ref_of(p.org_id), COUNT(jr.id)::int
		FROM runs jr
		JOIN projects p ON p.id = jr.project_id
		WHERE p.org_id IN (SELECT o.id FROM organizations o WHERE o.external_ref = ANY($1))
		  AND jr.state = 'running'
		GROUP BY p.org_id
	`, orgIDs)
	if err != nil {
		return nil, fmt.Errorf("bulk count executing runs by org: %w", err)
	}
	defer rows.Close()

	result := make(map[string]int, len(orgIDs))
	for rows.Next() {
		var orgID string
		var count int
		if err := rows.Scan(&orgID, &count); err != nil {
			return nil, fmt.Errorf("scanning bulk executing run count: %w", err)
		}
		result[orgID] = count
	}
	return result, rows.Err()
}

// ListOrgsWithExecutingRuns returns distinct org IDs that have at least one executing run.
func (q *Queries) ListOrgsWithExecutingRuns(ctx context.Context) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOrgsWithExecutingRuns")
	defer span.End()

	query := `
		SELECT DISTINCT org_ref_of(p.org_id)
		FROM runs jr
		JOIN projects p ON p.id = jr.project_id
		WHERE jr.state = 'running'
		  AND p.org_id IS NOT NULL`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("listing orgs with executing runs: %w", err)
	}
	defer rows.Close()

	var orgIDs []string
	for rows.Next() {
		var orgID string
		if err := rows.Scan(&orgID); err != nil {
			return nil, fmt.Errorf("scanning org_id: %w", err)
		}
		orgIDs = append(orgIDs, orgID)
	}
	return orgIDs, rows.Err()
}

type scanTarget interface {
	Scan(dest ...any) error
}

func marshalRetryPolicy(policy *domain.RetryPolicy) ([]byte, error) {
	if policy == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(policy)
	if err != nil {
		return nil, fmt.Errorf("marshal retry_policy: %w", err)
	}
	return encoded, nil
}

func scanJob(scanner scanTarget) (*domain.Job, error) {
	var job domain.Job
	var description *string
	var groupID *string
	var cron *string
	var payloadSchema []byte
	var tagsJSON []byte
	var fallbackEndpointURL *string
	var maxConcurrency *int
	var executionWindowCron *string
	var timezone *string
	var rateLimitMax *int
	var rateLimitWindowSecs *int
	var dedupWindowSecs *int
	var webhookURL *string
	var webhookSecret *string
	var runTTLSecs *int
	var retryStrategy *string
	var retryDelaysSecs []int
	var environmentID *string
	var versionID *string
	var versionPolicy *string
	var createdBy *string
	var updatedBy *string
	var maxConcurrencyPerKey *int
	var defaultRunMetadataJSON []byte
	var cronOverlapPolicy *string
	var resultSchema []byte
	var debounceWindowSecs *int
	var batchWindowSecs *int
	var batchMaxSize *int
	var executionMode *string
	var preferredRegions []string
	var queueName *string
	var onCompleteTriggerWorkflow *string
	var onCompleteTriggerJob *string
	var onCompletePayloadMapping []byte
	var onFailureTriggerJob *string
	var onFailureTriggerWorkflow *string
	var onFailurePayloadMapping []byte
	var pausedAt *time.Time
	var pauseReason *string
	var retryPolicyJSON []byte
	var runTimeoutSecs *int

	err := scanner.Scan(
		&job.ID,
		&job.ProjectID,
		&groupID,
		&job.Name,
		&job.Slug,
		&description,
		&cron,
		&payloadSchema,
		&tagsJSON,
		&job.EndpointURL,
		&fallbackEndpointURL,
		&job.MaxAttempts,
		&job.TimeoutSecs,
		&maxConcurrency,
		&executionWindowCron,
		&timezone,
		&rateLimitMax,
		&rateLimitWindowSecs,
		&dedupWindowSecs,
		&job.Enabled,
		&webhookURL,
		&webhookSecret,
		&runTTLSecs,
		&retryStrategy,
		&retryDelaysSecs,
		&environmentID,
		&job.Version,
		&versionID,
		&versionPolicy,
		&job.BackwardsCompatible,
		&createdBy,
		&updatedBy,
		&job.CreatedAt,
		&job.UpdatedAt,
		&maxConcurrencyPerKey,
		&defaultRunMetadataJSON,
		&job.RetryPriorityBoost,
		&job.DLQAlertThreshold,
		&job.QueueDepthAlertThreshold,
		&job.PoisonPillThreshold,
		&cronOverlapPolicy,
		&resultSchema,
		&debounceWindowSecs,
		&batchWindowSecs,
		&batchMaxSize,
		&executionMode,
		&preferredRegions,
		&queueName,
		&onCompleteTriggerWorkflow,
		&onCompleteTriggerJob,
		&onCompletePayloadMapping,
		&onFailureTriggerJob,
		&onFailureTriggerWorkflow,
		&onFailurePayloadMapping,
		&job.Paused,
		&pausedAt,
		&pauseReason,
		&job.EndpointSigningSecret,
		&job.CacheVersion,
		&retryPolicyJSON,
		&runTimeoutSecs,
	)
	if err != nil {
		return nil, err
	}
	if len(retryPolicyJSON) > 0 {
		if err := json.Unmarshal(retryPolicyJSON, &job.RetryPolicy); err != nil {
			return nil, fmt.Errorf("unmarshal retry_policy: %w", err)
		}
	}
	if runTimeoutSecs != nil {
		job.RunTimeoutSecs = *runTimeoutSecs
	}

	return applyScannedJobNullables(&job, scannedJobNullables{
		pausedAt: pausedAt, pauseReason: pauseReason,
		description: description, groupID: groupID, cron: cron,
		payloadSchema: payloadSchema, tagsJSON: tagsJSON,
		fallbackEndpointURL: fallbackEndpointURL,
		webhookURL:          webhookURL, webhookSecret: webhookSecret,
		runTTLSecs: runTTLSecs, maxConcurrency: maxConcurrency,
		executionWindowCron: executionWindowCron, timezone: timezone,
		rateLimitMax: rateLimitMax, rateLimitWindowSecs: rateLimitWindowSecs,
		dedupWindowSecs: dedupWindowSecs, retryStrategy: retryStrategy,
		retryDelaysSecs: retryDelaysSecs, environmentID: environmentID,
		versionID: versionID, versionPolicy: versionPolicy,
		createdBy: createdBy, updatedBy: updatedBy,
		maxConcurrencyPerKey: maxConcurrencyPerKey, defaultRunMetadataJSON: defaultRunMetadataJSON,
		cronOverlapPolicy: cronOverlapPolicy, resultSchema: resultSchema,
		debounceWindowSecs: debounceWindowSecs, batchWindowSecs: batchWindowSecs,
		batchMaxSize: batchMaxSize, executionMode: executionMode,
		preferredRegions: preferredRegions, queueName: queueName,
		onCompleteTriggerWorkflow: onCompleteTriggerWorkflow,
		onCompleteTriggerJob:      onCompleteTriggerJob,
		onCompletePayloadMapping:  onCompletePayloadMapping,
		onFailureTriggerJob:       onFailureTriggerJob,
		onFailureTriggerWorkflow:  onFailureTriggerWorkflow,
		onFailurePayloadMapping:   onFailurePayloadMapping,
	})
}

type scannedJobNullables struct {
	pausedAt                  *time.Time
	pauseReason               *string
	description               *string
	groupID                   *string
	cron                      *string
	payloadSchema             []byte
	tagsJSON                  []byte
	fallbackEndpointURL       *string
	webhookURL                *string
	webhookSecret             *string
	runTTLSecs                *int
	maxConcurrency            *int
	executionWindowCron       *string
	timezone                  *string
	rateLimitMax              *int
	rateLimitWindowSecs       *int
	dedupWindowSecs           *int
	retryStrategy             *string
	retryDelaysSecs           []int
	environmentID             *string
	versionID                 *string
	versionPolicy             *string
	createdBy                 *string
	updatedBy                 *string
	maxConcurrencyPerKey      *int
	defaultRunMetadataJSON    []byte
	cronOverlapPolicy         *string
	resultSchema              []byte
	debounceWindowSecs        *int
	batchWindowSecs           *int
	batchMaxSize              *int
	executionMode             *string
	preferredRegions          []string
	queueName                 *string
	onCompleteTriggerWorkflow *string
	onCompleteTriggerJob      *string
	onCompletePayloadMapping  []byte
	onFailureTriggerJob       *string
	onFailureTriggerWorkflow  *string
	onFailurePayloadMapping   []byte
}

//nolint:gocyclo,cyclop,funlen // flat nullable-to-field assignments, not meaningfully splittable.
func applyScannedJobNullables(job *domain.Job, n scannedJobNullables) (*domain.Job, error) {
	if n.pausedAt != nil {
		job.PausedAt = n.pausedAt
	}
	if n.pauseReason != nil {
		job.PauseReason = *n.pauseReason
	}
	if n.description != nil {
		job.Description = *n.description
	}
	if n.groupID != nil {
		job.GroupID = *n.groupID
	}
	if n.cron != nil {
		job.Cron = *n.cron
	}
	if n.payloadSchema != nil {
		job.PayloadSchema = json.RawMessage(n.payloadSchema)
	}
	if len(n.tagsJSON) > 0 {
		tags, err := unmarshalTags(n.tagsJSON)
		if err != nil {
			return nil, err
		}
		job.Tags = tags
	}
	if n.fallbackEndpointURL != nil {
		job.FallbackEndpointURL = *n.fallbackEndpointURL
	}
	if n.webhookURL != nil {
		job.WebhookURL = *n.webhookURL
	}
	if n.webhookSecret != nil {
		job.WebhookSecret = *n.webhookSecret
	}
	if n.runTTLSecs != nil {
		job.RunTTLSecs = *n.runTTLSecs
	}
	if n.maxConcurrency != nil {
		job.MaxConcurrency = *n.maxConcurrency
	}
	if n.executionWindowCron != nil {
		job.ExecutionWindowCron = *n.executionWindowCron
	}
	if n.timezone != nil {
		job.Timezone = *n.timezone
	}
	if n.rateLimitMax != nil {
		job.RateLimitMax = *n.rateLimitMax
	}
	if n.rateLimitWindowSecs != nil {
		job.RateLimitWindowSecs = *n.rateLimitWindowSecs
	}
	if n.dedupWindowSecs != nil {
		job.DedupWindowSecs = *n.dedupWindowSecs
	}
	if n.retryStrategy != nil {
		job.RetryStrategy = *n.retryStrategy
	}
	if len(n.retryDelaysSecs) > 0 {
		job.RetryDelaysSecs = n.retryDelaysSecs
	}
	if n.environmentID != nil {
		job.EnvironmentID = *n.environmentID
	}
	if n.versionID != nil {
		job.VersionID = *n.versionID
	}
	if n.versionPolicy != nil {
		job.VersionPolicy = domain.VersionPolicy(*n.versionPolicy)
	}
	if n.createdBy != nil {
		job.CreatedBy = *n.createdBy
	}
	if n.updatedBy != nil {
		job.UpdatedBy = *n.updatedBy
	}
	if n.maxConcurrencyPerKey != nil {
		job.MaxConcurrencyPerKey = *n.maxConcurrencyPerKey
	}
	if hasNonEmptyJSONObject(n.defaultRunMetadataJSON) {
		if err := json.Unmarshal(n.defaultRunMetadataJSON, &job.DefaultRunMetadata); err != nil {
			return nil, fmt.Errorf("unmarshal default_run_metadata: %w", err)
		}
	}
	if n.cronOverlapPolicy != nil {
		job.CronOverlapPolicy = domain.CronOverlapPolicy(*n.cronOverlapPolicy)
	}
	if n.resultSchema != nil {
		job.ResultSchema = json.RawMessage(n.resultSchema)
	}
	if n.debounceWindowSecs != nil {
		job.DebounceWindowSecs = *n.debounceWindowSecs
	}
	if n.batchWindowSecs != nil {
		job.BatchWindowSecs = *n.batchWindowSecs
	}
	if n.batchMaxSize != nil {
		job.BatchMaxSize = *n.batchMaxSize
	}
	if n.executionMode != nil && *n.executionMode != "" {
		job.ExecutionMode = domain.ExecutionMode(*n.executionMode)
	}
	if job.ExecutionMode == "" {
		job.ExecutionMode = domain.ExecutionModeHTTP
	}
	if len(n.preferredRegions) > 0 {
		job.PreferredRegions = n.preferredRegions
	}
	if n.queueName != nil && *n.queueName != "" {
		job.Queue = *n.queueName
	}
	if n.onCompleteTriggerWorkflow != nil {
		job.OnCompleteTriggerWorkflow = *n.onCompleteTriggerWorkflow
	}
	if n.onCompleteTriggerJob != nil {
		job.OnCompleteTriggerJob = *n.onCompleteTriggerJob
	}
	if n.onCompletePayloadMapping != nil {
		job.OnCompletePayloadMapping = json.RawMessage(n.onCompletePayloadMapping)
	}
	if n.onFailureTriggerJob != nil {
		job.OnFailureTriggerJob = *n.onFailureTriggerJob
	}
	if n.onFailureTriggerWorkflow != nil {
		job.OnFailureTriggerWorkflow = *n.onFailureTriggerWorkflow
	}
	if n.onFailurePayloadMapping != nil {
		job.OnFailurePayloadMapping = json.RawMessage(n.onFailurePayloadMapping)
	}

	return job, nil
}

func hasNonEmptyJSONObject(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	value := string(raw)
	return value != "{}" && value != "null"
}

// ListJobsByTag lists the jobs of the scope that carry the tag key, and the
// value when one is given, newest first.
func (q *Queries) ListJobsByTag(ctx context.Context, scope TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobsByTag")
	defer span.End()

	projectID, environmentID, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("list jobs by tag: %w", err)
	}

	base := `
		SELECT id, project_id, group_id, name, slug, description, cron, payload_schema,
		       tags, endpoint_url, fallback_endpoint_url, max_attempts, timeout_secs, max_concurrency, execution_window_cron, timezone,
		       rate_limit_max, rate_limit_window_secs, dedup_window_secs,
		       enabled, webhook_url, webhook_secret, run_ttl_secs, retry_strategy, retry_delays_secs, environment_id, version, version_id, version_policy, backwards_compatible, created_by, updated_by, created_at, updated_at,
		       max_concurrency_per_key, default_run_metadata, retry_priority_boost, dlq_alert_threshold, queue_depth_alert_threshold, poison_pill_threshold, cron_overlap_policy, result_schema, debounce_window_secs, batch_window_secs, batch_max_size, execution_mode, preferred_regions, queue_name, on_complete_trigger_workflow, on_complete_trigger_job, on_complete_payload_mapping, on_failure_trigger_job, on_failure_trigger_workflow, on_failure_payload_mapping,
			       paused, paused_at, pause_reason, endpoint_signing_secret, cache_version, retry_policy, run_timeout_secs
		FROM jobs
		WHERE project_id = $1
		  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)
		  AND ` + liveProject("$1")

	args := sqlArgs{projectID, environmentID, tagKey}
	if tagValue == "" {
		base += ` AND tags ? $3`
	} else {
		base += ` AND tags ->> $3 = ` + args.add(tagValue)
	}

	base += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	base += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, base, args...)
	if err != nil {
		return nil, fmt.Errorf("list jobs by tag: %w", err)
	}
	defer rows.Close()

	jobs := make([]domain.Job, 0, limit)
	for rows.Next() {
		job, scanErr := scanJob(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list jobs by tag scan: %w", scanErr)
		}
		jobs = append(jobs, *job)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list jobs by tag rows: %w", err)
	}

	return jobs, nil
}

func marshalTags(tags map[string]string) ([]byte, error) {
	if len(tags) == 0 {
		return []byte(`{}`), nil
	}

	encoded, err := json.Marshal(tags)
	if err != nil {
		return nil, fmt.Errorf("marshal job tags: %w", err)
	}
	return encoded, nil
}

func unmarshalTags(raw []byte) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}

	var tags map[string]string
	if err := json.Unmarshal(raw, &tags); err != nil {
		return nil, fmt.Errorf("unmarshal job tags: %w", err)
	}
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}

// marshalJSONBOrDefault marshals v as JSON for a JSONB column.
// Returns defaultVal when v is nil or empty.
func marshalJSONBOrDefault(v any, defaultVal string) []byte {
	switch val := v.(type) {
	case nil:
		return []byte(defaultVal)
	case map[string]string:
		if len(val) == 0 {
			return []byte(defaultVal)
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return []byte(defaultVal)
	}
	return b
}

// PauseJob pauses a job of the scope.
func (q *Queries) PauseJob(ctx context.Context, scope TenantScope, id, reason string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PauseJob")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("pause job: %w", err)
	}

	query := `
		WITH updated AS (
			UPDATE jobs
			SET paused = TRUE,
			    paused_at = NOW(),
			    pause_reason = $2,
			    updated_at = NOW()
			WHERE id = $1 AND project_id = $3
			  AND ($4::text = '' OR environment_id = NULLIF($4::text, '')::uuid)
			  AND ` + liveProject("$3") + `
			  AND (paused IS DISTINCT FROM TRUE OR pause_reason IS DISTINCT FROM $2)
			RETURNING 1
		),
		existing AS (
			SELECT 1
			FROM jobs
			WHERE id = $1 AND project_id = $3
			  AND ($4::text = '' OR environment_id = NULLIF($4::text, '')::uuid)
			  AND ` + liveProject("$3") + `
			  AND NOT EXISTS (SELECT 1 FROM updated)
		)
		SELECT EXISTS (SELECT 1 FROM updated UNION ALL SELECT 1 FROM existing)`
	var found bool
	err = q.db.QueryRow(ctx, query, id, reason, projectID, environmentID).Scan(&found)
	if err != nil {
		return fmt.Errorf("pause job: %w", err)
	}
	if !found {
		return ErrJobNotFound
	}
	return nil
}

// ResumeJob resumes a job of the scope.
func (q *Queries) ResumeJob(ctx context.Context, scope TenantScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResumeJob")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("resume job: %w", err)
	}

	query := `
		WITH updated AS (
			UPDATE jobs
			SET paused = FALSE,
			    paused_at = NULL,
			    pause_reason = NULL,
			    updated_at = NOW()
			WHERE id = $1 AND project_id = $2
			  AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
			  AND ` + liveProject("$2") + `
			  AND (paused IS DISTINCT FROM FALSE OR paused_at IS NOT NULL OR pause_reason IS NOT NULL)
			RETURNING 1
		),
		existing AS (
			SELECT 1
			FROM jobs
			WHERE id = $1 AND project_id = $2
			  AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
			  AND ` + liveProject("$2") + `
			  AND NOT EXISTS (SELECT 1 FROM updated)
		)
		SELECT EXISTS (SELECT 1 FROM updated UNION ALL SELECT 1 FROM existing)`
	var found bool
	err = q.db.QueryRow(ctx, query, id, projectID, environmentID).Scan(&found)
	if err != nil {
		return fmt.Errorf("resume job: %w", err)
	}
	if !found {
		return ErrJobNotFound
	}
	return nil
}

// UpdateJobEndpoint persists a new endpoint URL, optional fallback URL, and
// signing secret for a job. Callers are responsible for SSRF-validating the
// URLs and generating a fresh signing secret before calling this method.
func (q *Queries) UpdateJobEndpoint(ctx context.Context, scope TenantScope, jobID, endpointURL, fallbackURL, signingSecret string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateJobEndpoint")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update job endpoint: %w", err)
	}

	query := `
		WITH current_job AS (
			SELECT * FROM jobs WHERE id = $1 AND project_id = $2
			  AND ($6::text = '' OR environment_id = NULLIF($6::text, '')::uuid)
			  AND ` + liveProject("$2") + `
			FOR UPDATE
		), superseded AS (
			` + jobVersionRow("current_job", "uuidv7()") + `
		), updated AS (
			UPDATE jobs AS j
			SET endpoint_url            = $3,
			    fallback_endpoint_url   = $4,
			    endpoint_signing_secret = $5,
			    version                 = j.version + 1,
			    version_id              = uuidv7(),
			    updated_at              = NOW()
			FROM current_job
			WHERE j.id = current_job.id
			RETURNING j.*
		)
		` + jobVersionRow("updated", "uuidv7()")

	var fallback *string
	if fallbackURL != "" {
		fallback = &fallbackURL
	}

	tag, err := q.db.Exec(ctx, query, jobID, projectID, endpointURL, fallback, signingSecret, environmentID)
	if err != nil {
		return fmt.Errorf("update job endpoint: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotFound
	}
	return nil
}
