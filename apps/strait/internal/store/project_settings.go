package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// SettingsDecodeError means a stored jsonb setting does not match its type.
type SettingsDecodeError struct {
	Column string
	Cause  error
}

// Error implements error.
func (e *SettingsDecodeError) Error() string {
	return "decode project_settings." + e.Column + ": " + fmt.Sprint(e.Cause)
}

// Unwrap returns the decoding failure.
func (e *SettingsDecodeError) Unwrap() error { return e.Cause }

// encodeProjectPreferences checks preferences against their type before they
// are written.
func encodeProjectPreferences(p domain.ProjectPreferences) ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("encode project preferences: %w", err)
	}
	return raw, nil
}

// decodeProjectPreferences reads a stored value, refusing anything the type
// does not declare.
func decodeProjectPreferences(raw []byte) (domain.ProjectPreferences, error) {
	var p domain.ProjectPreferences
	if len(raw) == 0 {
		return p, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&p); err != nil {
		return domain.ProjectPreferences{}, &SettingsDecodeError{Column: keyPreferences, Cause: err}
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return domain.ProjectPreferences{}, &SettingsDecodeError{Column: keyPreferences, Cause: errors.New("trailing data")}
	}
	if err := p.Validate(); err != nil {
		return domain.ProjectPreferences{}, &SettingsDecodeError{Column: keyPreferences, Cause: err}
	}
	return p, nil
}

// GetProjectSettings returns the project's settings, with the defaults for a
// project that has changed none.
func (q *Queries) GetProjectSettings(ctx context.Context, scope ProjectScope) (domain.ProjectSettings, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetProjectSettings")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return domain.ProjectSettings{}, fmt.Errorf("get project settings: %w", err)
	}
	settings := domain.DefaultProjectSettings(projectID)
	var timezone *string
	var preferences []byte
	err = q.db.QueryRow(ctx, `
		SELECT timezone, retention_runs_days, retention_record_days, retention_record_forever,
		       min_schedule_interval_secs, COALESCE(max_key_lifetime_days, 0), preferences,
		       max_reported_cost_per_run_microusd, COALESCE(retention_dead_letter_days, 0), max_child_runs, max_lineage_depth,
		       retention_events_days, hidden_fields, `+workflowLimitColumns+`
		FROM project_settings
		WHERE project_id = $1 AND `+liveProject("$1"), projectID,
	).Scan(&timezone, &settings.RetentionRunsDays, &settings.RetentionRecordDays, &settings.RetentionRecordForever,
		&settings.MinScheduleIntervalSecs, &settings.MaxKeyLifetimeDays, &preferences,
		&settings.MaxReportedCostPerRunMicroUSD, &settings.RetentionDeadLetterDays, &settings.MaxChildRuns, &settings.MaxLineageDepth,
		&settings.RetentionEventsDays, &settings.HiddenFields,
		&settings.WorkflowMaxSteps, &settings.WorkflowMaxBranches, &settings.WorkflowCleanupTimeoutSecs)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return settings, nil
		}
		return domain.ProjectSettings{}, fmt.Errorf("get project settings: %w", err)
	}
	if timezone != nil && *timezone != "" {
		settings.Timezone = *timezone
	}
	if settings.Preferences, err = decodeProjectPreferences(preferences); err != nil {
		return domain.ProjectSettings{}, fmt.Errorf("get project settings: %w", err)
	}
	return settings, nil
}

// UpdateProjectSettings changes the settings the patch sets and leaves the
// rest. The write runs in the target project's row level security context: the
// change events it captures belong to that project, which need not be the one
// the surrounding request transaction names.
func (q *Queries) UpdateProjectSettings(ctx context.Context, scope ProjectScope, patch domain.ProjectSettingsPatch) error {
	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update project settings: %w", err)
	}
	return q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		return q.writeProjectSettings(ctx, scope, patch)
	})
}

//nolint:maintidx // One upsert with a parameter per setting.
func (q *Queries) writeProjectSettings(ctx context.Context, scope ProjectScope, patch domain.ProjectSettingsPatch) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateProjectSettings")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update project settings: %w", err)
	}
	if err := patch.Validate(); err != nil {
		return fmt.Errorf("update project settings: %w", err)
	}
	if patch.Empty() {
		return nil
	}
	var preferences *string
	if patch.Preferences != nil {
		raw, err := encodeProjectPreferences(*patch.Preferences)
		if err != nil {
			return fmt.Errorf("update project settings: %w", err)
		}
		encoded := string(raw)
		preferences = &encoded
	}
	if err := q.requireWritableProject(ctx, projectID); err != nil {
		return fmt.Errorf("update project settings: %w", err)
	}
	// Postgres types a COALESCE of two bare parameters as text, so the defaults
	// carry their type.
	_, err = q.db.Exec(ctx, `
		INSERT INTO project_settings AS s (
			project_id, timezone, retention_runs_days, retention_record_days, retention_record_forever,
			min_schedule_interval_secs, max_key_lifetime_days, preferences, max_reported_cost_per_run_microusd,
			retention_dead_letter_days, max_child_runs, max_lineage_depth, retention_events_days, hidden_fields,
			workflow_max_steps, workflow_max_branches, workflow_cleanup_timeout_secs)
		VALUES (
			$1, COALESCE($2, 'UTC'), COALESCE($3, $9::int), COALESCE($4, $10::int), COALESCE($5, FALSE),
			COALESCE($6, $11::int), COALESCE($7, 0), COALESCE($8::jsonb, '{}'::jsonb), COALESCE($12::bigint, $13::bigint),
			NULLIF($14::int, 0), COALESCE($15, $17::int), COALESCE($16, $18::int), COALESCE($19, $20::int), COALESCE($21::text[], '{}'),
			$22, $23, $24)
		ON CONFLICT (project_id) DO UPDATE SET
			timezone                   = COALESCE($2, s.timezone),
			retention_runs_days        = COALESCE($3, s.retention_runs_days),
			retention_record_days      = COALESCE($4, s.retention_record_days),
			retention_record_forever   = COALESCE($5, s.retention_record_forever),
			min_schedule_interval_secs = COALESCE($6, s.min_schedule_interval_secs),
			max_key_lifetime_days      = COALESCE($7, s.max_key_lifetime_days),
			preferences                = COALESCE($8::jsonb, s.preferences),
			max_reported_cost_per_run_microusd = COALESCE($12::bigint, s.max_reported_cost_per_run_microusd),
			retention_dead_letter_days = CASE WHEN $14::int IS NULL THEN s.retention_dead_letter_days ELSE NULLIF($14::int, 0) END,
			max_child_runs             = COALESCE($15, s.max_child_runs),
			max_lineage_depth          = COALESCE($16, s.max_lineage_depth),
			retention_events_days      = COALESCE($19, s.retention_events_days),
			hidden_fields              = COALESCE($21::text[], s.hidden_fields),
			workflow_max_steps         = COALESCE($22, s.workflow_max_steps),
			workflow_max_branches      = COALESCE($23, s.workflow_max_branches),
			workflow_cleanup_timeout_secs      = COALESCE($24, s.workflow_cleanup_timeout_secs)
		-- A patch that changes nothing leaves the row, and so its cache version, alone.
		WHERE ROW(s.timezone, s.retention_runs_days, s.retention_record_days, s.retention_record_forever,
		          s.min_schedule_interval_secs, s.max_key_lifetime_days, s.preferences,
		          s.max_reported_cost_per_run_microusd, s.retention_dead_letter_days, s.max_child_runs, s.max_lineage_depth,
		          s.retention_events_days, s.hidden_fields, s.workflow_max_steps, s.workflow_max_branches, s.workflow_cleanup_timeout_secs)
		      IS DISTINCT FROM
		      ROW(COALESCE($2, s.timezone), COALESCE($3, s.retention_runs_days), COALESCE($4, s.retention_record_days),
		          COALESCE($5, s.retention_record_forever), COALESCE($6, s.min_schedule_interval_secs),
		          COALESCE($7, s.max_key_lifetime_days), COALESCE($8::jsonb, s.preferences),
		          COALESCE($12::bigint, s.max_reported_cost_per_run_microusd),
		          CASE WHEN $14::int IS NULL THEN s.retention_dead_letter_days ELSE NULLIF($14::int, 0) END,
		          COALESCE($15, s.max_child_runs), COALESCE($16, s.max_lineage_depth),
		          COALESCE($19, s.retention_events_days), COALESCE($21::text[], s.hidden_fields),
		          COALESCE($22, s.workflow_max_steps), COALESCE($23, s.workflow_max_branches), COALESCE($24, s.workflow_cleanup_timeout_secs))`,
		projectID, patch.Timezone, patch.RetentionRunsDays, patch.RetentionRecordDays, patch.RetentionRecordForever,
		patch.MinScheduleIntervalSecs, patch.MaxKeyLifetimeDays, preferences,
		domain.DefaultRunRetentionDays, domain.MinRecordRetentionDays, domain.DefaultMinScheduleIntervalSecs,
		patch.MaxReportedCostPerRunMicroUSD, domain.DefaultMaxReportedCostPerRunMicroUSD,
		patch.RetentionDeadLetterDays,
		patch.MaxChildRuns, patch.MaxLineageDepth, domain.DefaultMaxChildRuns, domain.DefaultMaxLineageDepth,
		patch.RetentionEventsDays, domain.DefaultEventRetentionDays, patch.HiddenFields,
		patch.WorkflowMaxSteps, patch.WorkflowMaxBranches, patch.WorkflowCleanupTimeoutSecs,
	)
	if err != nil {
		return fmt.Errorf("update project settings: %w", err)
	}
	return nil
}

// GetRecordRetention returns how long the project keeps record entries.
func (q *Queries) GetRecordRetention(ctx context.Context, scope ProjectScope) (domain.RecordRetention, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRecordRetention")
	defer span.End()

	settings, err := q.GetProjectSettings(ctx, scope)
	if err != nil {
		return domain.RecordRetention{}, fmt.Errorf("get record retention: %w", err)
	}
	return domain.RecordRetention{Days: settings.RetentionRecordDays, Forever: settings.RetentionRecordForever}, nil
}

// workflowLimitColumns are the workflow limits of a settings row, with the default for each that is not set.
var workflowLimitColumns = fmt.Sprintf(
	"COALESCE(workflow_max_steps, %d), COALESCE(workflow_max_branches, %d), COALESCE(workflow_cleanup_timeout_secs, %d)",
	domain.DefaultWorkflowMaxSteps, domain.DefaultWorkflowMaxBranches, domain.DefaultWorkflowCleanupTimeoutSecs)

// WorkflowRunLimits returns what the project allows each of its workflow runs, with the defaults for a project
// that has changed none. ProjectQuota.WorkflowLimits has the same from a quota that is read already.
func (q *Queries) WorkflowRunLimits(ctx context.Context, scope ProjectScope) (domain.WorkflowLimits, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.WorkflowRunLimits")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return domain.WorkflowLimits{}, fmt.Errorf("get workflow limits: %w", err)
	}
	limits := domain.DefaultWorkflowLimits()
	var cleanupSecs int
	err = q.db.QueryRow(ctx, `SELECT `+workflowLimitColumns+`
		FROM project_settings WHERE project_id = $1`, projectID).Scan(&limits.Steps, &limits.Branches, &cleanupSecs)
	if errors.Is(err, pgx.ErrNoRows) {
		return limits, nil
	}
	if err != nil {
		return domain.WorkflowLimits{}, fmt.Errorf("get workflow limits: %w", err)
	}
	limits.Cleanup = time.Duration(cleanupSecs) * time.Second
	return limits, nil
}

// GetProjectQuota returns the project's limits and schedule settings, or nil
// when the project has changed none.
//
//nolint:cyclop,gocyclo,maintidx // One statement and one field per setting.
func (q *Queries) GetProjectQuota(ctx context.Context, scope ProjectScope) (*ProjectQuota, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetProjectQuota")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get project quota: %w", err)
	}

	query := `
		SELECT project_id, max_queued_runs, max_running_runs, max_jobs, timezone,
		       (SELECT b.limit_microusd FROM cost_budgets b
		        WHERE b.project_id = $1 AND b.scope_kind = 'project' AND b.period = 'day' AND b.on_breach = 'block'),
		       rate_limit_requests, rate_limit_window_secs, default_region,
		       max_memory_per_key_bytes, max_memory_per_job_bytes, max_key_lifetime_days, min_schedule_interval_secs,
		       max_child_runs, max_lineage_depth, ` + workflowLimitColumns + `, cache_version
		FROM project_settings
		WHERE project_id = $1`

	quota := &ProjectQuota{}
	var maxQueued *int
	var maxExecuting *int
	var maxJobs *int
	var timezone *string
	var maxDailyCost *int64
	var rateLimitRequests *int
	var rateLimitWindowSecs *int
	var defaultRegion *string
	var maxMemoryPerKeyBytes *int
	var maxMemoryPerJobBytes *int
	var maxKeyLifetimeDays *int
	err = q.db.QueryRow(ctx, query, projectID).Scan(
		&quota.ProjectID,
		&maxQueued,
		&maxExecuting,
		&maxJobs,
		&timezone,
		&maxDailyCost,
		&rateLimitRequests,
		&rateLimitWindowSecs,
		&defaultRegion,
		&maxMemoryPerKeyBytes,
		&maxMemoryPerJobBytes,
		&maxKeyLifetimeDays,
		&quota.MinScheduleIntervalSecs,
		&quota.MaxChildRuns,
		&quota.MaxLineageDepth,
		&quota.WorkflowMaxSteps,
		&quota.WorkflowMaxBranches,
		&quota.WorkflowCleanupTimeoutSecs,
		&quota.CacheVersion,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("get project quota: %w", err)
	}

	if maxQueued != nil {
		quota.MaxQueuedRuns = *maxQueued
	}
	if maxExecuting != nil {
		quota.MaxExecutingRuns = *maxExecuting
	}
	if maxJobs != nil {
		quota.MaxJobs = *maxJobs
	}
	if timezone != nil {
		quota.Timezone = *timezone
	}
	if maxDailyCost != nil {
		quota.MaxDailyCostMicrousd = *maxDailyCost
	}
	if rateLimitRequests != nil {
		quota.RateLimitRequests = *rateLimitRequests
	}
	if rateLimitWindowSecs != nil {
		quota.RateLimitWindowSecs = *rateLimitWindowSecs
	}
	if defaultRegion != nil {
		quota.DefaultRegion = *defaultRegion
	}
	if maxMemoryPerKeyBytes != nil {
		quota.MaxMemoryPerKeyBytes = *maxMemoryPerKeyBytes
	}
	if maxMemoryPerJobBytes != nil {
		quota.MaxMemoryPerJobBytes = *maxMemoryPerJobBytes
	}
	if maxKeyLifetimeDays != nil {
		quota.MaxKeyLifetimeDays = *maxKeyLifetimeDays
	}

	return quota, nil
}

// UpdateProjectDefaultRegion sets the project's default region.
func (q *Queries) UpdateProjectDefaultRegion(ctx context.Context, scope ProjectScope, defaultRegion string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateProjectDefaultRegion")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update project default region: %w", err)
	}
	_, err = q.db.Exec(ctx, `
		INSERT INTO project_settings (project_id, default_region)
		VALUES ($1, $2)
		ON CONFLICT (project_id) DO UPDATE SET default_region = EXCLUDED.default_region
		WHERE project_settings.default_region IS DISTINCT FROM EXCLUDED.default_region`,
		projectID, defaultRegion)
	if err != nil {
		return fmt.Errorf("update project default region: %w", err)
	}
	return nil
}

// GetAuditExportRowCap returns the per-project override for the maximum
// number of rows a single audit export may stream. A return value of 0
// means "no override": the caller must fall back to the server-wide
// default (config.AuditExportRowCapDefault).
//
// Absent rows (projects with no project_settings entry) yield 0 as well,
// so a project without any quota row is indistinguishable from a project
// that explicitly inherits the default.
func (q *Queries) GetAuditExportRowCap(ctx context.Context, projectID string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetAuditExportRowCap")
	defer span.End()

	var rowCap int64
	err := q.db.QueryRow(ctx, `
		SELECT audit_export_row_cap
		FROM project_settings
		WHERE project_id = $1
	`, projectID).Scan(&rowCap)
	if err != nil {
		// No row yet: treat as "inherit default".
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		return 0, fmt.Errorf("get audit export row cap: %w", err)
	}
	return rowCap, nil
}

// SetAuditExportRowCap persists a per-project override for the audit
// export row cap. 0 means "inherit the server default". Negative values
// are rejected by the API handler before this is called; the store
// enforces no extra validation.
//
// Upserts into project_settings so a project without any prior quota row
// still gets its cap recorded. Every other column keeps its default.
func (q *Queries) SetAuditExportRowCap(ctx context.Context, projectID string, rowCap int64) error {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetAuditExportRowCap")
	defer span.End()

	_, err := q.db.Exec(ctx, `
		INSERT INTO project_settings (project_id, audit_export_row_cap)
		VALUES ($1, $2)
		ON CONFLICT (project_id) DO UPDATE SET audit_export_row_cap = EXCLUDED.audit_export_row_cap
	`, projectID, rowCap)
	if err != nil {
		return fmt.Errorf("set audit export row cap: %w", err)
	}
	return nil
}
