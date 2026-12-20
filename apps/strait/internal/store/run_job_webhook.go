package store

import "strconv"

// defaultJobWebhookAttempts is how often the webhook of a job is tried when the server says nothing else.
const defaultJobWebhookAttempts = 3

// movesNoJobRun, in place of the attempts of a job webhook, is for a set move whose candidates hold no job run. Its
// statement has no webhook to write and leaves the effect out.
const movesNoJobRun = 0

// SetWebhookMaxAttempts sets how many attempts the webhook of a job gets (WEBHOOK_MAX_ATTEMPTS). Every Queries that
// can end a run needs it, because the statement that ends the run writes the delivery.
func (q *Queries) SetWebhookMaxAttempts(attempts int) {
	q.webhookMaxAttempts = attempts
}

// jobWebhookAttempts is the attempts of a job webhook that a statement of q writes.
func (q *Queries) jobWebhookAttempts() int {
	if q.webhookMaxAttempts <= 0 {
		return defaultJobWebhookAttempts
	}
	return q.webhookMaxAttempts
}

// runJobWebhookEffect writes the delivery of the job's own webhook for the job runs of moved that ended, in the
// statement that ends them, so that no end of a run can be without it and none is written for an end that did not
// commit. source selects them from moved as m, as for runChargeEffect, which it follows everywhere. attempts is the SQL
// of the attempts the delivery gets.
//
// The address is the one of the job's version the run is of. The secret is not on the row: the delivery is signed with
// the webhook secret of its project.
//
// The key names the run, which ends once: a dead letter is replayed as another run. No foreign key leads out of webhook_deliveries to
// the run, the job or the project, so the insert locks no row of theirs; the rows are written in run id order for the
// unique index.
func runJobWebhookEffect(source, attempts string) string {
	return `run_job_webhooks AS (
	INSERT INTO webhook_deliveries (
		run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts, next_retry_at,
		payload, payload_size_bytes, event_type, project_id, environment_id, dedupe_key)
	SELECT e.id, e.definition_id, e.url, 'exponential', 'pending', 0, e.max_attempts, now(),
	       e.body, octet_length(e.body::text), 'run.' || e.state, e.project_id, e.environment_id,
	       'run-end:' || e.id
	FROM (
		SELECT m.id, m.definition_id, m.state, m.project_id, m.environment_id,
		       ` + attempts + ` AS max_attempts,
		       CASE WHEN v.job_id IS NULL THEN j.webhook_url ELSE v.webhook_url END AS url,
		       jsonb_build_object(
			       'run_id', m.id, 'job_id', m.definition_id, 'project_id', m.project_id, 'status', m.state,
			       'attempt', m.attempt, 'timestamp', to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'))
			       || CASE WHEN m.result IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('result', m.result) END
			       || CASE WHEN m.result_ref IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('result_ref', m.result_ref) END
			       || CASE WHEN COALESCE(m.error, '') = '' THEN '{}'::jsonb ELSE jsonb_build_object('error', m.error) END AS body
		FROM ` + source + `
		JOIN jobs j ON j.id = m.definition_id AND j.project_id = m.project_id
		LEFT JOIN job_versions v ON v.job_id = j.id AND v.version = m.job_version AND v.version <> j.version
		WHERE m.kind = 'job' AND m.state NOT IN ` + runUnfinishedStates + ` AND m.from_state IN ` + runUnfinishedStates + `
	) e
	WHERE e.url <> ''
	ORDER BY e.id
	ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL AND dedupe_key <> '' DO NOTHING
)`
}

// runJobWebhookEffectTimes is runJobWebhookEffect for a number of attempts that the statement is built for. It is empty
// for movesNoJobRun.
func runJobWebhookEffectTimes(source string, attempts int) string {
	if attempts == movesNoJobRun {
		return ""
	}
	return ",\n" + runJobWebhookEffect(source, strconv.Itoa(attempts))
}
