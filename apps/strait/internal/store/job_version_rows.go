package store

import (
	"strings"

	"github.com/samber/lo"
)

// jobVersionColumns are the columns a job_versions row copies from its job, in jobs' names.
//
//nolint:goconst // A column list reads as one.
var jobVersionColumns = []string{
	"version_id", "name", "slug", "description", "cron", "payload_schema", fieldTags, "endpoint_url",
	"fallback_endpoint_url", "max_attempts", "timeout_secs", "max_concurrency", "run_window_cron",
	"timezone", "rate_limit_max", "rate_limit_window_secs", "dedup_window_secs", "webhook_url",
	"webhook_secret", "run_ttl_secs", "retry_strategy", "retry_delays_secs", "environment_id", "group_id",
	"project_id", "enabled", "backwards_compatible", "created_by", "updated_by", "max_concurrency_per_key",
	"default_run_metadata", "retry_priority_boost", "dlq_alert_threshold",
	"queue_depth_alert_threshold", "poison_pill_threshold", "cron_overlap_policy", "result_schema",
	"debounce_window_secs", "batch_window_secs", "batch_max_size", "dispatch_mode", "preferred_regions",
	"queue_name", "on_complete_trigger_workflow", "on_complete_trigger_job", "on_complete_payload_mapping",
	"on_failure_trigger_job", "on_failure_trigger_workflow", "on_failure_payload_mapping", "paused",
	"paused_at", "pause_reason", "endpoint_signing_secret", "retry_policy", "run_timeout_secs",
}

// jobVersionRow writes the job_versions row of the version each job row of source is at. id is
// the SQL expression of a new row's id. A row already written for that version takes the job's
// present values, so a change that makes no version (a pause, a group move) is on the row before
// the next version supersedes it.
func jobVersionRow(source, id string) string {
	updates := lo.Map(jobVersionColumns, func(column string, _ int) string {
		return column + " = EXCLUDED." + column
	})
	columns := strings.Join(jobVersionColumns, ", ")
	return "INSERT INTO job_versions (id, job_id, version, " + columns + ")\n" +
		"SELECT " + id + ", s.id, s.version, " + columns + " FROM " + source + " s\n" +
		"ON CONFLICT (job_id, version) DO UPDATE SET " + strings.Join(updates, ", ")
}
