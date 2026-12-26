package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The statements the event relay runs once per pass for all of its events: one
// read of where they may deliver to and one insert per delivery table.

// OutboxWebhookTarget is an active webhook subscription, without its secret.
type OutboxWebhookTarget struct {
	ID         string
	ProjectID  string
	URL        string
	EventTypes []string
}

// OutboxChannelTarget is an enabled notification channel, without its
// configuration.
type OutboxChannelTarget struct {
	ID        string
	ProjectID string
	// EnvironmentID is empty for a channel of the whole project.
	EnvironmentID string
	// Type is one of the domain.ChannelType names.
	Type string
}

// OutboxSinkTargets are the places the run events of some projects may deliver
// to.
type OutboxSinkTargets struct {
	Webhooks []OutboxWebhookTarget
	Channels []OutboxChannelTarget
	// LogDrainProjects are the projects that have a log drain.
	LogDrainProjects []string
}

// OutboxWebhookDelivery is a webhook delivery an event calls for.
type OutboxWebhookDelivery struct {
	Delivery domain.WebhookDelivery
	// EventType and ChangedAt find the same delivery written by the transaction
	// that changed the run, which began when its event says it was created. For
	// an event wait, ChangedAt bounds the search for a delivery written after the
	// wait's commit.
	EventType string
	ChangedAt time.Time
}

// OutboxEventWait is what the relay reads about an event wait. The capture
// trigger leaves these out of the event: live subscribers receive its payload,
// and a notify URL can carry a token.
type OutboxEventWait struct {
	ProjectID   string
	EventKey    string
	SourceType  string
	TriggerType string
	TimeoutSecs int
	RequestedAt time.Time
	ExpiresAt   time.Time
	NotifyURL   string
}

// ListOutboxEventWaits returns the event waits that still exist, by id.
func (q *Queries) ListOutboxEventWaits(ctx context.Context, system SystemScope, triggerIDs []string) (map[string]OutboxEventWait, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOutboxEventWaits")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list outbox event waits: %w", err)
	}
	const query = `
		SELECT id, project_id::text, event_key, source_type, trigger_type, timeout_secs, requested_at, expires_at,
		       COALESCE(notify_url, '')
		FROM run_waits
		WHERE id = ANY($1::text[])`
	rows, err := q.db.Query(ctx, query, triggerIDs)
	if err != nil {
		return nil, fmt.Errorf("list outbox event waits: %w", err)
	}
	defer rows.Close()

	waits := make(map[string]OutboxEventWait, len(triggerIDs))
	for rows.Next() {
		var (
			id   string
			wait OutboxEventWait
		)
		if err := rows.Scan(&id, &wait.ProjectID, &wait.EventKey, &wait.SourceType, &wait.TriggerType,
			&wait.TimeoutSecs,
			&wait.RequestedAt, &wait.ExpiresAt, &wait.NotifyURL); err != nil {
			return nil, fmt.Errorf("scan outbox event wait: %w", err)
		}
		waits[id] = wait
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox event waits: %w", err)
	}
	return waits, nil
}

// ListOutboxSinkTargets returns the active webhook subscriptions and the enabled
// notification channels of the projects, and which of them have a log drain. The
// relay reads them in the pass that writes to them, so a target that is removed
// or disabled gets nothing from a later pass. A disabled log drain still counts:
// its cursor catches up when it is enabled again.
func (q *Queries) ListOutboxSinkTargets(ctx context.Context, system SystemScope, projectIDs []string) (OutboxSinkTargets, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOutboxSinkTargets")
	defer span.End()

	var targets OutboxSinkTargets
	if err := bindSystemScope(system); err != nil {
		return targets, fmt.Errorf("list outbox sink targets: %w", err)
	}
	if len(projectIDs) == 0 {
		return targets, nil
	}
	const query = `
		SELECT id::text, project_id::text, 'webhook', webhook_url, event_types, created_at, '', ''
		FROM webhook_subscriptions
		WHERE project_id = ANY($1::uuid[]) AND active
		UNION ALL
		SELECT id::text, project_id::text, 'channel', '', '{}'::text[], created_at, COALESCE(environment_id::text, ''), channel_type
		FROM notification_channels
		WHERE project_id = ANY($1::uuid[]) AND enabled
		UNION ALL
		SELECT '', project_id::text, 'log_drain', '', '{}'::text[], max(created_at), '', ''
		FROM log_drains
		WHERE project_id = ANY($1::uuid[])
		GROUP BY project_id
		ORDER BY 6 DESC`
	rows, err := q.db.Query(ctx, query, projectIDs)
	if err != nil {
		return targets, fmt.Errorf("list outbox sink targets: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			target        OutboxWebhookTarget
			kind          string
			created       time.Time
			environmentID string
			channelType   string
		)
		if err := rows.Scan(&target.ID, &target.ProjectID, &kind, &target.URL, &target.EventTypes, &created, &environmentID, &channelType); err != nil {
			return OutboxSinkTargets{}, fmt.Errorf("scan outbox sink target: %w", err)
		}
		switch kind {
		case "webhook":
			targets.Webhooks = append(targets.Webhooks, target)
		case "channel":
			targets.Channels = append(targets.Channels, OutboxChannelTarget{
				ID: target.ID, ProjectID: target.ProjectID, EnvironmentID: environmentID, Type: channelType,
			})
		default:
			targets.LogDrainProjects = append(targets.LogDrainProjects, target.ProjectID)
		}
	}
	if err := rows.Err(); err != nil {
		return OutboxSinkTargets{}, fmt.Errorf("list outbox sink targets: %w", err)
	}
	return targets, nil
}

// CreateOutboxWebhookDeliveries writes the deliveries in one statement. It skips
// one whose dedupe key is taken, and one the transaction that changed the run
// already wrote. The project of a row is read from its run, job or
// subscription, and is the nil uuid when none is left, which no tenant matches.
//
//nolint:maintidx // One bulk insert with an array parameter per column.
func (q *Queries) CreateOutboxWebhookDeliveries(ctx context.Context, system SystemScope, deliveries []OutboxWebhookDelivery) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateOutboxWebhookDeliveries")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("create webhook deliveries: %w", err)
	}
	n := len(deliveries)
	if n == 0 {
		return nil
	}
	var (
		ids, urls, retryPolicies, statuses = make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		projects, payloads                 = make([]string, n), make([]string, n)
		dedupeKeys, eventTypes             = make([]string, n), make([]string, n)
		runs, jobs                         = make([]*string, n), make([]*string, n)
		subscriptions, triggers            = make([]*string, n), make([]*string, n)
		eventIDs                           = make([]*string, n)
		maxAttempts                        = make([]int, n)
		nextRetries                        = make([]*time.Time, n)
		changedAts                         = make([]time.Time, n)
	)
	for i := range deliveries {
		d := &deliveries[i].Delivery
		id := d.ID
		if id == "" {
			id = domain.NewIDString()
		}
		ids[i], runs[i], jobs[i] = id, outboxNullable(d.RunID), outboxNullable(d.JobID)
		urls[i], retryPolicies[i], statuses[i] = d.WebhookURL, d.RetryPolicy, d.Status
		maxAttempts[i], nextRetries[i] = d.MaxAttempts, d.NextRetryAt
		subscriptions[i], triggers[i] = outboxNullable(d.SubscriptionID), outboxNullable(d.EventTriggerID)
		projects[i], payloads[i] = d.ProjectID, string(d.Payload)
		dedupeKeys[i], eventIDs[i] = d.DedupeKey, outboxNullable(d.EventID)
		eventTypes[i], changedAts[i] = deliveries[i].EventType, deliveries[i].ChangedAt
	}

	// run-kinds: all. It reads the project and the environment of the run of a delivery.
	const query = `
		INSERT INTO webhook_deliveries (
			id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts, next_retry_at,
			subscription_id, payload, payload_size_bytes, dedupe_key, event_trigger_id, event_id, project_id, environment_id)
		SELECT d.id, d.run_id, d.job_id,
		       COALESCE((SELECT s.webhook_url FROM webhook_subscriptions s WHERE s.id = d.subscription_id), d.url), NULLIF(d.retry_policy, ''), d.status, 0, d.max_attempts, d.next_retry_at,
		       d.subscription_id, d.payload::jsonb, octet_length(d.payload::jsonb::text), NULLIF(d.dedupe_key, ''),
		       d.event_trigger_id, d.event_id,
		       COALESCE(
		           (SELECT r.project_id FROM runs r WHERE r.id = d.run_id),
		           (SELECT t.project_id FROM run_waits t WHERE t.id = d.event_trigger_id),
		           (SELECT j.project_id FROM jobs j WHERE j.id = d.job_id),
		           (SELECT s.project_id FROM webhook_subscriptions s WHERE s.id = d.subscription_id),
		           '00000000-0000-0000-0000-000000000000'::uuid),
		       CASE WHEN d.run_id IS NOT NULL THEN (SELECT r.environment_id FROM runs r WHERE r.id = d.run_id)
		            ELSE COALESCE(
		                (SELECT t.environment_id FROM run_waits t WHERE t.id = d.event_trigger_id),
		                (SELECT j.environment_id FROM jobs j WHERE j.id = d.job_id),
		                (SELECT s.environment_id FROM webhook_subscriptions s WHERE s.id = d.subscription_id))
		       END
		FROM unnest(
			$1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], $6::text[], $7::int[], $8::timestamptz[],
			$9::uuid[], $10::text[], $11::text[], $12::uuid[], $13::text[], $14::timestamptz[], $15::text[],
			$16::uuid[]
		) AS d(id, run_id, job_id, url, retry_policy, status, max_attempts, next_retry_at,
		       subscription_id, payload, dedupe_key, project_id, event_type, changed_at, event_trigger_id, event_id)
		WHERE NOT EXISTS (
			SELECT 1 FROM webhook_deliveries w
			WHERE w.project_id = d.project_id AND w.run_id = d.run_id AND w.subscription_id = d.subscription_id
			  AND w.created_at = d.changed_at AND w.payload->>'type' = d.event_type)
		  -- An instance of the release before this one writes a wait's delivery
		  -- itself, after it commits the wait. The search reads every delivery of the
		  -- project since the event, and a join would make it for the deliveries of
		  -- runs too, so CASE keeps it to those of waits.
		  AND CASE WHEN d.event_trigger_id IS NULL THEN true ELSE NOT EXISTS (
			SELECT 1 FROM webhook_deliveries w
			WHERE w.project_id = d.project_id
			  AND w.created_at >= d.changed_at AND w.event_trigger_id = d.event_trigger_id) END
		ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL AND dedupe_key <> '' DO NOTHING`
	if _, err := q.db.Exec(ctx, query,
		ids, runs, jobs, urls, retryPolicies, statuses, maxAttempts, nextRetries,
		subscriptions, payloads, dedupeKeys, projects, eventTypes, changedAts, triggers, eventIDs,
	); err != nil {
		return fmt.Errorf("create webhook deliveries: %w", err)
	}
	return nil
}

// OutboxStepStage is what the definition of a step asks to tell channels about it,
// with the project and the environment of its pipeline run.
type OutboxStepStage struct {
	ProjectID     string
	EnvironmentID string
	Config        json.RawMessage
}

// ListOutboxStepStages returns the stage notifications of the step runs whose
// definition has any, as their runs' pipeline version defines them.
func (q *Queries) ListOutboxStepStages(ctx context.Context, system SystemScope, stepRunIDs []string) (map[string]OutboxStepStage, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOutboxStepStages")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list outbox step stages: %w", err)
	}
	stepRunIDs = outboxRunIDs(stepRunIDs)
	stages := make(map[string]OutboxStepStage)
	if len(stepRunIDs) == 0 {
		return stages, nil
	}
	const query = `
		WITH moved AS MATERIALIZED (
			SELECT s.id, s.step_ref, r.project_id, r.environment_id, r.definition_id, r.job_version
			FROM pipeline_step_runs s
			JOIN runs r ON r.id = s.pipeline_run_id AND r.kind = 'pipeline'
			WHERE s.id = ANY($1::uuid[])
		), told AS MATERIALIZED (
			-- Each version document is read once, however many of its steps moved.
			SELECT v.pipeline_id, v.version, step ->> 'step_ref' AS step_ref, step -> 'stage_notifications' AS config
			FROM (SELECT DISTINCT definition_id, job_version FROM moved) d
			JOIN pipeline_versions v ON v.pipeline_id = d.definition_id AND v.version = d.job_version
			CROSS JOIN LATERAL jsonb_path_query(v.definition, '$.steps[*] ? (exists(@.stage_notifications))') step
		)
		SELECT m.id::text, m.project_id::text, COALESCE(m.environment_id::text, ''), t.config
		FROM moved m
		JOIN told t ON t.pipeline_id = m.definition_id AND t.version = m.job_version AND t.step_ref = m.step_ref
		WHERE t.config <> 'null'::jsonb`
	rows, err := q.db.Query(ctx, query, stepRunIDs)
	if err != nil {
		return nil, fmt.Errorf("list outbox step stages: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			id     string
			stage  OutboxStepStage
			config []byte
		)
		if err := rows.Scan(&id, &stage.ProjectID, &stage.EnvironmentID, &config); err != nil {
			return nil, fmt.Errorf("scan outbox step stage: %w", err)
		}
		stage.Config = config
		stages[id] = stage
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list outbox step stages: %w", err)
	}
	return stages, nil
}

// CreateOutboxNotificationDeliveries writes the deliveries in one statement,
// skipping those whose dedupe key is taken.
func (q *Queries) CreateOutboxNotificationDeliveries(ctx context.Context, system SystemScope, deliveries []domain.NotificationDelivery) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateOutboxNotificationDeliveries")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("create notification deliveries: %w", err)
	}
	n := len(deliveries)
	if n == 0 {
		return nil
	}
	var (
		ids, channels, projects = make([]string, n), make([]string, n), make([]string, n)
		eventTypes, payloads    = make([]string, n), make([]string, n)
		statuses, dedupeKeys    = make([]string, n), make([]string, n)
		maxAttempts             = make([]int, n)
		nextRetries             = make([]*time.Time, n)
	)
	for i := range deliveries {
		d := &deliveries[i]
		id := d.ID
		if id == "" {
			id = domain.NewIDString()
		}
		ids[i], channels[i], projects[i] = id, d.ChannelID, d.ProjectID
		eventTypes[i], payloads[i], statuses[i] = d.EventType, string(d.Payload), d.Status
		maxAttempts[i], nextRetries[i], dedupeKeys[i] = d.MaxAttempts, d.NextRetryAt, d.DedupeKey
	}

	const query = `
		INSERT INTO notification_deliveries (
			id, channel_id, project_id, event_type, payload, status, max_attempts, next_retry_at, dedupe_key,
			environment_id)
		SELECT d.id, d.channel_id, d.project_id, d.event_type, d.payload::jsonb, d.status, d.max_attempts,
		       d.next_retry_at, NULLIF(d.dedupe_key, ''),
		       (SELECT c.environment_id FROM notification_channels c WHERE c.id = d.channel_id)
		FROM unnest(
			$1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], $6::text[], $7::int[], $8::timestamptz[], $9::text[]
		) AS d(id, channel_id, project_id, event_type, payload, status, max_attempts, next_retry_at, dedupe_key)
		ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL AND dedupe_key <> '' DO NOTHING`
	if _, err := q.db.Exec(ctx, query,
		ids, channels, projects, eventTypes, payloads, statuses, maxAttempts, nextRetries, dedupeKeys,
	); err != nil {
		return fmt.Errorf("create notification deliveries: %w", err)
	}
	return nil
}
