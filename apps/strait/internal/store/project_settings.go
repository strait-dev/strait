package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// SettingsDecodeError means a stored jsonb setting does not match its type.
type SettingsDecodeError struct {
	Column string
	Cause  error
}

// Error implements error.
func (e *SettingsDecodeError) Error() string {
	return fmt.Sprintf("decode project_settings.%s: %v", e.Column, e.Cause)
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
		return domain.ProjectPreferences{}, &SettingsDecodeError{Column: "preferences", Cause: err}
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return domain.ProjectPreferences{}, &SettingsDecodeError{Column: "preferences", Cause: errors.New("trailing data")}
	}
	if err := p.Validate(); err != nil {
		return domain.ProjectPreferences{}, &SettingsDecodeError{Column: "preferences", Cause: err}
	}
	return p, nil
}

// GetProjectSettings returns the project's settings, with the defaults for a
// project that has changed none.
func (q *Queries) GetProjectSettings(ctx context.Context, scope ProjectScope) (domain.ProjectSettings, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetProjectSettings")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return domain.ProjectSettings{}, fmt.Errorf("get project settings: %w", err)
	}
	settings := domain.DefaultProjectSettings(projectID)
	var timezone *string
	var preferences []byte
	err = q.db.QueryRow(ctx, `
		SELECT timezone, retention_runs_days, retention_record_days, retention_record_forever,
		       min_schedule_interval_secs, COALESCE(max_key_lifetime_days, 0), preferences
		FROM project_settings
		WHERE project_id = $1 AND `+liveProject("$1"), projectID,
	).Scan(&timezone, &settings.RetentionRunsDays, &settings.RetentionRecordDays, &settings.RetentionRecordForever,
		&settings.MinScheduleIntervalSecs, &settings.MaxKeyLifetimeDays, &preferences)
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
// rest.
func (q *Queries) UpdateProjectSettings(ctx context.Context, scope ProjectScope, patch domain.ProjectSettingsPatch) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateProjectSettings")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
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
	_, err = q.db.Exec(ctx, `
		INSERT INTO project_settings AS s (
			project_id, timezone, retention_runs_days, retention_record_days, retention_record_forever,
			min_schedule_interval_secs, max_key_lifetime_days, preferences)
		VALUES (
			$1, COALESCE($2, 'UTC'), COALESCE($3, $9), COALESCE($4, $10), COALESCE($5, FALSE),
			COALESCE($6, $11), COALESCE($7, 0), COALESCE($8::jsonb, '{}'::jsonb))
		ON CONFLICT (project_id) DO UPDATE SET
			timezone                   = COALESCE($2, s.timezone),
			retention_runs_days        = COALESCE($3, s.retention_runs_days),
			retention_record_days      = COALESCE($4, s.retention_record_days),
			retention_record_forever   = COALESCE($5, s.retention_record_forever),
			min_schedule_interval_secs = COALESCE($6, s.min_schedule_interval_secs),
			max_key_lifetime_days      = COALESCE($7, s.max_key_lifetime_days),
			preferences                = COALESCE($8::jsonb, s.preferences)`,
		projectID, patch.Timezone, patch.RetentionRunsDays, patch.RetentionRecordDays, patch.RetentionRecordForever,
		patch.MinScheduleIntervalSecs, patch.MaxKeyLifetimeDays, preferences,
		domain.DefaultRunRetentionDays, domain.MinRecordRetentionDays, domain.DefaultMinScheduleIntervalSecs,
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

// GetProjectQuota returns the project's limits and schedule settings, or nil
// when the project has changed none.
func (q *Queries) GetProjectQuota(ctx context.Context, scope ProjectScope) (*ProjectQuota, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetProjectQuota")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("get project quota: %w", err)
	}

	query := `
		SELECT project_id, max_queued_runs, max_executing_runs, max_jobs, timezone, max_cost_per_run_microusd, max_daily_cost_microusd,
		       rate_limit_requests, rate_limit_window_secs, default_region,
		       max_memory_per_key_bytes, max_memory_per_job_bytes, max_key_lifetime_days, min_schedule_interval_secs, cache_version
		FROM project_settings
		WHERE project_id = $1`

	quota := &ProjectQuota{}
	var maxQueued *int
	var maxExecuting *int
	var maxJobs *int
	var timezone *string
	var maxCostPerRun *int64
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
		&maxCostPerRun,
		&maxDailyCost,
		&rateLimitRequests,
		&rateLimitWindowSecs,
		&defaultRegion,
		&maxMemoryPerKeyBytes,
		&maxMemoryPerJobBytes,
		&maxKeyLifetimeDays,
		&quota.MinScheduleIntervalSecs,
		&quota.CacheVersion,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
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
	if maxCostPerRun != nil {
		quota.MaxCostPerRunMicrousd = *maxCostPerRun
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

	projectID, _, err := bindScope(ctx, scope)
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

// AuditRetentionOverride is a per-project override of the server-wide
// audit retention window. Populated from project_settings.audit_retention_days.
//
// Days > 0 means "retain for N days, overriding the default". Days == 0 with
// audit_retention_override_set=true is interpreted at the scheduler layer
// (see scheduler.reapAuditEvents) as "disable retention trimming for this
// project entirely". Default quota rows have override_set=false and inherit
// the server-wide default.
type AuditRetentionOverride struct {
	ProjectID string
	Days      int
}

// ListAuditRetentionOverrides returns every project that has a non-default
// audit_retention_days set in project_settings. Projects without a row (or
// with the default value) are left to the server-wide default applied by
// the reaper.
func (q *Queries) ListAuditRetentionOverrides(ctx context.Context) ([]AuditRetentionOverride, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListAuditRetentionOverrides")
	defer span.End()

	rows, err := q.db.Query(ctx, `
		SELECT project_id, audit_retention_days
		FROM project_settings
		WHERE COALESCE(audit_retention_override_set, FALSE) = TRUE
	`)
	if err != nil {
		return nil, fmt.Errorf("list audit retention overrides: %w", err)
	}
	defer rows.Close()

	var out []AuditRetentionOverride
	for rows.Next() {
		var ov AuditRetentionOverride
		if err := rows.Scan(&ov.ProjectID, &ov.Days); err != nil {
			return nil, fmt.Errorf("scan audit retention override: %w", err)
		}
		out = append(out, ov)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate audit retention overrides: %w", err)
	}
	return out, nil
}

// GetAuditRetentionDays returns the per-project audit retention override
// in project_settings.audit_retention_days. The second return value reports
// whether an explicit override row is present:
//
//   - (N, true, nil):  project has an explicit override (including N = 0,
//     which means "disable retention trimming for this project").
//   - (0, false, nil): no override row exists; the caller should fall back
//     to config.AuditRetentionDefaultDays.
//
// The distinction matters: an explicit 0 must NOT be confused with absence.
// An absent row means "inherit the default"; an explicit 0 means "never
// trim" and the reaper honors that by skipping the project.
func (q *Queries) GetAuditRetentionDays(ctx context.Context, projectID string) (int, bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetAuditRetentionDays")
	defer span.End()

	var days int
	var overrideSet bool
	err := q.db.QueryRow(ctx, `
		SELECT audit_retention_days, COALESCE(audit_retention_override_set, FALSE)
		FROM project_settings
		WHERE project_id = $1
	`, projectID).Scan(&days, &overrideSet)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("get audit retention days: %w", err)
	}
	if !overrideSet {
		// Row exists for unrelated quota settings, but no retention override
		// was explicitly configured.
		return 0, false, nil
	}
	return days, true, nil
}

// SetAuditRetentionDays persists a per-project audit retention override.
// A value of 0 is a legitimate, meaningful setting: it tells the reaper
// to skip the project entirely. Negative values are rejected by the API
// handler before this method is called; the store performs no extra
// validation.
//
// Upserts into project_settings so a project without any prior quota row
// still gets its retention recorded without disturbing other columns.
func (q *Queries) SetAuditRetentionDays(ctx context.Context, projectID string, days int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetAuditRetentionDays")
	defer span.End()

	if days < 0 || days > domain.MaxAuditRetentionDays {
		return fmt.Errorf("set audit retention days: days must be between 0 and %d", domain.MaxAuditRetentionDays)
	}

	_, err := q.db.Exec(ctx, `
		INSERT INTO project_settings (project_id, audit_retention_days, audit_retention_override_set)
		VALUES ($1, $2, TRUE)
		ON CONFLICT (project_id) DO UPDATE SET
			audit_retention_days = EXCLUDED.audit_retention_days,
			audit_retention_override_set = TRUE
	`, projectID, days)
	if err != nil {
		return fmt.Errorf("set audit retention days: %w", err)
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
