package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

type runWebhookPayload struct {
	RunID     string          `json:"run_id"`
	JobID     string          `json:"job_id"`
	ProjectID string          `json:"project_id"`
	Status    string          `json:"status"`
	Attempt   int             `json:"attempt"`
	Result    json.RawMessage `json:"result,omitempty"`
	// ResultRef is set in place of Result when the result is kept in object storage.
	ResultRef *domain.ValueRef `json:"result_ref,omitempty"`
	Error     string           `json:"error,omitempty"`
	Timestamp time.Time        `json:"timestamp"`
}

func (q *Queries) CreateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWebhookDelivery")
	defer span.End()

	if d.ID == "" {
		d.ID = domain.NewIDString()
	}

	// project_id is derived at insert time from whichever FK is populated.
	// The COALESCE mirrors the backfill precedence used by migration 000183.
	// Rows with no resolvable parent get the nil uuid, which no project can have,
	// so the column is never NULL and no tenant policy matches the row.
	payload := webhookDeliveryPayload(d)
	var payloadArg any
	if len(payload) > 0 {
		payloadArg = payload
	}
	// run-kinds: all. It reads the project and the environment of the run of a delivery.
	query := `
		INSERT INTO webhook_deliveries (id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts, last_status_code, last_error, next_retry_at, delivered_at, event_trigger_id, subscription_id, webhook_secret, payload, payload_size_bytes, dedupe_key, project_id, environment_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16::jsonb, COALESCE(octet_length($16::jsonb::text), 0), NULLIF($17, ''),
			COALESCE(
				(SELECT jr.project_id FROM runs jr WHERE jr.id = $2),
				(SELECT et.project_id FROM run_waits et WHERE et.id = $13),
				(SELECT j.project_id  FROM jobs j           WHERE j.id  = $3),
				(SELECT ws.project_id FROM webhook_subscriptions ws WHERE ws.id = $14),
				'00000000-0000-0000-0000-000000000000'::uuid
			),
			CASE WHEN $2::uuid IS NOT NULL THEN (SELECT jr.environment_id FROM runs jr WHERE jr.id = $2)
			     ELSE COALESCE(
			         (SELECT et.environment_id FROM run_waits et WHERE et.id = $13),
			         (SELECT j.environment_id  FROM jobs j           WHERE j.id  = $3),
			         (SELECT ws.environment_id FROM webhook_subscriptions ws WHERE ws.id = $14))
			END)
		ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL AND dedupe_key <> '' DO NOTHING
		RETURNING created_at, updated_at`

	err := q.db.QueryRow(ctx, query,
		d.ID,
		dbscan.NilIfEmptyString(d.RunID),
		dbscan.NilIfEmptyString(d.JobID),
		d.WebhookURL,
		dbscan.NilIfEmptyString(d.RetryPolicy),
		d.Status, d.Attempts, d.MaxAttempts,
		d.LastStatusCode, dbscan.NilIfEmptyString(d.LastError), d.NextRetryAt, d.DeliveredAt,
		dbscan.NilIfEmptyString(d.EventTriggerID),
		dbscan.NilIfEmptyString(d.SubscriptionID),
		dbscan.NilIfEmptyString(d.WebhookSecret),
		payloadArg,
		d.DedupeKey,
	).Scan(&d.CreatedAt, &d.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) && d.DedupeKey != "" {
			return nil
		}
		return fmt.Errorf("create webhook delivery: %w", err)
	}
	return nil
}

func webhookDeliveryPayload(d *domain.WebhookDelivery) json.RawMessage {
	if d == nil {
		return nil
	}
	if len(d.Payload) > 0 {
		return d.Payload
	}
	if d.LastError == "" {
		return nil
	}
	var payload json.RawMessage
	if json.Unmarshal([]byte(d.LastError), &payload) == nil {
		return payload
	}
	return nil
}

// NewRunWebhookDelivery is the delivery of a job's own webhook for the state run is in.
// That state must be final: the webhook says how the run ended.
func NewRunWebhookDelivery(job *domain.Job, run *domain.JobRun, maxAttempts int) (RunDelivery, error) {
	switch {
	case job == nil:
		return RunDelivery{}, errors.New("nil job")
	case run == nil:
		return RunDelivery{}, errors.New("nil run")
	case run.ID == "":
		return RunDelivery{}, errors.New("missing run id")
	case run.JobID == "":
		return RunDelivery{}, errors.New("missing job id")
	case job.WebhookURL == "":
		return RunDelivery{}, errors.New("missing webhook url")
	case !run.Status.IsFinal():
		return RunDelivery{}, errors.New("run is not in a final state")
	}
	if maxAttempts <= 0 {
		maxAttempts = 3
	}

	payload, err := json.Marshal(runWebhookPayload{
		RunID:     run.ID,
		JobID:     run.JobID,
		ProjectID: run.ProjectID,
		Status:    string(run.Status),
		Attempt:   run.Attempt,
		Result:    run.Result,
		ResultRef: run.ResultRef,
		Error:     run.Error,
		Timestamp: time.Now().UTC(),
	})
	if err != nil {
		return RunDelivery{}, fmt.Errorf("marshal payload: %w", err)
	}

	return RunDelivery{
		EventType: "run." + string(run.Status),
		Delivery: domain.WebhookDelivery{
			ID:            domain.NewIDString(),
			RunID:         run.ID,
			JobID:         run.JobID,
			ProjectID:     run.ProjectID,
			WebhookURL:    job.WebhookURL,
			WebhookSecret: job.WebhookSecret,
			RetryPolicy:   domain.WebhookRetryPolicyExponential,
			Status:        domain.WebhookStatusPending,
			MaxAttempts:   maxAttempts,
			Payload:       payload,
		},
	}, nil
}

func (q *Queries) EnqueueRunWebhook(ctx context.Context, job *domain.Job, run *domain.JobRun, maxAttempts int) (*domain.WebhookDelivery, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EnqueueRunWebhook")
	defer span.End()

	built, err := NewRunWebhookDelivery(job, run, maxAttempts)
	if err != nil {
		return nil, fmt.Errorf("enqueue run webhook: %w", err)
	}
	d := &built.Delivery

	// EnqueueRunWebhook has the run in scope so project_id is known
	// upfront: pass it as an explicit parameter rather than using the
	// COALESCE subquery that CreateWebhookDelivery relies on.
	//
	// run-kinds: all. It reads the environment of the run of a delivery.
	query := `
		INSERT INTO webhook_deliveries (
			id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts, next_retry_at,
			webhook_secret, payload, payload_size_bytes, event_type, project_id, environment_id
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW(), $9, $10::jsonb, octet_length($10::jsonb::text), $11, $12,
			(SELECT r.environment_id FROM runs r WHERE r.id = $2))
		RETURNING next_retry_at, created_at, updated_at`

	err = q.db.QueryRow(
		ctx,
		query,
		d.ID,
		d.RunID,
		d.JobID,
		d.WebhookURL,
		d.RetryPolicy,
		d.Status,
		d.Attempts,
		d.MaxAttempts,
		dbscan.NilIfEmptyString(d.WebhookSecret),
		[]byte(d.Payload),
		built.EventType,
		d.ProjectID,
	).Scan(&d.NextRetryAt, &d.CreatedAt, &d.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("enqueue run webhook: %w", err)
	}

	return d, nil
}

func (q *Queries) UpdateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateWebhookDelivery")
	defer span.End()

	query := `
		UPDATE webhook_deliveries
		SET webhook_retry_policy = $1, status = $2, attempts = $3, last_status_code = $4, last_error = $5,
			next_retry_at = $6, delivered_at = $7, last_response_body = COALESCE($8, last_response_body),
			claim_token = NULL, lease_expires_at = NULL, updated_at = NOW()
		WHERE id = $9
		RETURNING updated_at`

	return q.db.QueryRow(ctx, query,
		dbscan.NilIfEmptyString(d.RetryPolicy),
		d.Status, d.Attempts, d.LastStatusCode, dbscan.NilIfEmptyString(d.LastError),
		d.NextRetryAt, d.DeliveredAt, d.LastResponseBody, d.ID,
	).Scan(&d.UpdatedAt)
}

// ClaimDueWebhookDeliveries leases due deliveries, oldest first, taking at most
// claim.Limit in all and, for each endpoint host, no more than claim.PerHost
// minus what the node already holds. claim.Reserved of the limit go only to
// hosts holding none, one each. A host with a long backlog does not crowd out
// the others: when the oldest rows cannot fill the claim, it walks a bounded
// number of hosts from claim.Start and reads the head of each.
//
//nolint:maintidx // One claim statement with its per-host limits.
func (q *Queries) ClaimDueWebhookDeliveries(ctx context.Context, claim domain.WebhookClaim) ([]domain.WebhookDelivery, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimDueWebhookDeliveries")
	defer span.End()

	if claim.Limit <= 0 {
		return nil, nil
	}
	if claim.PerHost <= 0 {
		claim.PerHost = claim.Limit
	}
	if claim.Lease <= 0 {
		claim.Lease = 2 * time.Minute
	}
	claim.Reserved = min(max(claim.Reserved, 0), claim.Limit)
	hosts := make([]string, 0, len(claim.InFlight))
	held := make([]int, 0, len(claim.InFlight))
	for host, count := range claim.InFlight {
		hosts = append(hosts, host)
		held = append(held, count)
	}

	// webhook_claim_candidates picks the rows without a lock; this locks them in
	// key order, so two claims and a late outcome never wait on each other in a
	// cycle, and checks again that each is still due, so a row another node
	// leased in between is left out. The locks are held until the update, so it
	// needs no check of its own: a check there moves the planner off the primary
	// key. The empty
	// concatenation keeps the planner on the primary key: while the statistics
	// lag behind a burst, it would read every due row through a partial index to
	// find these few. The model is specs/rowclaim.
	// run-kinds: all. It reads the trace of the run that the delivery names.
	query := `
		WITH claimable AS (
			SELECT locked.id, candidates.host, candidates.walked
			FROM (
				SELECT c.id, c.host, c.walked
				FROM webhook_claim_candidates($1, $2, $3, $4::text[], $5::int[], $6) AS c
				ORDER BY c.id
			) AS candidates
			CROSS JOIN LATERAL (
				SELECT wd.id FROM webhook_deliveries wd
				WHERE wd.id = candidates.id
				  AND wd.status || '' = 'pending' AND wd.next_retry_at <= NOW()
				  AND (wd.claim_token IS NULL OR wd.lease_expires_at IS NULL OR wd.lease_expires_at <= NOW())
				FOR UPDATE OF wd
			) locked
		),
		claimed AS (
			UPDATE webhook_deliveries wd
			SET claim_token = $7,
			    lease_expires_at = NOW() + make_interval(secs => $8),
			    updated_at = NOW()
			FROM claimable
			WHERE wd.id = claimable.id AND wd.id = ANY (ARRAY(SELECT id FROM claimable))
			RETURNING wd.id, wd.run_id, wd.job_id, wd.webhook_url, wd.webhook_retry_policy, wd.status, wd.attempts, wd.max_attempts,
			          wd.last_status_code, wd.last_error, wd.next_retry_at, wd.delivered_at, wd.created_at, wd.updated_at,
			          wd.event_trigger_id, wd.subscription_id, wd.payload, wd.webhook_secret, wd.project_id,
			          wd.claim_token, wd.lease_expires_at, claimable.host, claimable.walked, wd.event_id
		)
		SELECT claimed.id, claimed.run_id, claimed.job_id, claimed.webhook_url, claimed.webhook_retry_policy, claimed.status,
		       claimed.attempts, claimed.max_attempts, claimed.last_status_code, claimed.last_error, claimed.next_retry_at,
		       claimed.delivered_at, claimed.created_at, claimed.updated_at, claimed.event_trigger_id, claimed.subscription_id,
		       claimed.payload, claimed.webhook_secret, claimed.project_id AS delivery_project_id, claimed.project_id AS scope_project_id,
		       COALESCE(org_ref_of(p.org_id), ''), claimed.claim_token, claimed.lease_expires_at, claimed.host, claimed.walked, claimed.event_id,
		       -- The trace of the event while its outbox row is kept, and then that of the run.
		       COALESCE((SELECT o.trace_context FROM event_outbox o WHERE o.id = claimed.event_id),
		                (SELECT ` + runTraceparentSQL("r") + ` FROM runs r WHERE r.id = claimed.run_id), '')
		FROM claimed
		LEFT JOIN projects p ON p.id = claimed.project_id
		ORDER BY claimed.next_retry_at, claimed.created_at`

	rows, err := q.db.Query(ctx, query,
		claim.Limit, claim.Reserved, claim.PerHost, hosts, held, claim.Start,
		domain.NewIDString(), claim.Lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("claim due webhook deliveries: %w", err)
	}
	defer rows.Close()

	deliveries := make([]domain.WebhookDelivery, 0, claim.Limit)
	for rows.Next() {
		d, err := scanClaimedWebhookDelivery(rows)
		if err != nil {
			return nil, fmt.Errorf("claim due webhook deliveries scan: %w", err)
		}
		deliveries = append(deliveries, *d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim due webhook deliveries rows: %w", err)
	}
	return deliveries, nil
}

// UpdateClaimedWebhookDeliveries writes the outcomes of claimed deliveries in
// one statement. An outcome applies only while its claim still holds the row.
// It returns the ids written.
//
//nolint:maintidx // one statement with one array for each column
func (q *Queries) UpdateClaimedWebhookDeliveries(ctx context.Context, deliveries []*domain.WebhookDelivery) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateClaimedWebhookDeliveries")
	defer span.End()

	n := len(deliveries)
	if n == 0 {
		return nil, nil
	}
	var (
		ids, tokens, statuses    = make([]string, n), make([]string, n), make([]string, n)
		policies, lastErrors     = make([]*string, n), make([]*string, n)
		responses                = make([]*string, n)
		attempts                 = make([]int, n)
		statusCodes              = make([]*int, n)
		nextRetries, deliveredAt = make([]*time.Time, n), make([]*time.Time, n)
	)
	for i, d := range deliveries {
		ids[i], tokens[i], statuses[i], attempts[i] = d.ID, d.ClaimToken, d.Status, d.Attempts
		policies[i] = lo.EmptyableToPtr(d.RetryPolicy)
		lastErrors[i] = lo.EmptyableToPtr(d.LastError)
		statusCodes[i], nextRetries[i], deliveredAt[i] = d.LastStatusCode, d.NextRetryAt, d.DeliveredAt
		responses[i] = d.LastResponseBody
	}

	// The rows are locked in key order, as the claim locks them. A claim that
	// read a row just before its lease was written holds that row's lock until
	// its statement ends, so an outcome that took its rows in another order could
	// wait on a claim that waits on it.
	rows, err := q.db.Query(ctx, `
		WITH locked AS MATERIALIZED (
			SELECT o.id, o.retry_policy, o.status, o.attempts, o.status_code, o.last_error, o.next_retry_at, o.delivered_at,
			       o.response_body
			FROM (
				SELECT * FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[], $5::int[], $6::int[], $7::text[],
				                     $8::timestamptz[], $9::timestamptz[], $10::text[])
				     AS u(id, claim_token, retry_policy, status, attempts, status_code, last_error, next_retry_at, delivered_at,
				          response_body)
				ORDER BY u.id
			) o
			CROSS JOIN LATERAL (
				SELECT wd.id FROM webhook_deliveries wd
				WHERE wd.id = o.id AND wd.claim_token = o.claim_token
				FOR UPDATE OF wd
			) l
		)
		UPDATE webhook_deliveries wd
		SET webhook_retry_policy = locked.retry_policy, status = locked.status, attempts = locked.attempts,
		    last_status_code = locked.status_code, last_error = locked.last_error, next_retry_at = locked.next_retry_at,
		    delivered_at = locked.delivered_at, last_response_body = COALESCE(locked.response_body, wd.last_response_body),
		    claim_token = NULL, lease_expires_at = NULL, updated_at = NOW()
		FROM locked
		WHERE wd.id = locked.id
		RETURNING wd.id`,
		ids, tokens, policies, statuses, attempts, statusCodes, lastErrors, nextRetries, deliveredAt, responses)
	if err != nil {
		return nil, fmt.Errorf("update claimed webhook deliveries: %w", err)
	}
	written, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("update claimed webhook deliveries rows: %w", err)
	}
	return written, nil
}

// GetWebhookDeliveryScoped reads a delivery of the project. A delivery of another project, or of a
// deleted one, is not found, with the error of an id that has no row.
func (q *Queries) GetWebhookDeliveryScoped(ctx context.Context, scope TenantScope, id string) (*domain.WebhookDelivery, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWebhookDeliveryScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get webhook delivery: %w", err)
	}

	// Explicit project scoping (in addition to RLS) per the dual-layer isolation
	// standard. Deliveries are owned either directly (project_id) or via their job
	// (job_id -> jobs.project_id), so both ownership paths are checked.
	query := `SELECT id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts,
					 last_status_code, last_error, next_retry_at, delivered_at, created_at, updated_at,
					 event_trigger_id, subscription_id, payload, webhook_secret, project_id, waiting_for
			  FROM webhook_deliveries
			  WHERE id = $1
			    AND (project_id = $2 OR job_id IN (SELECT id FROM jobs WHERE project_id = $2))
			    AND ` + liveProject("$2")
	args := sqlArgs{id, projectID}
	query += inEnvironment(&args, "environment_id", environmentID)

	d, err := scanWebhookDelivery(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrWebhookDeliveryNotFound
		}
		return nil, fmt.Errorf("get webhook delivery: %w", err)
	}
	return d, nil
}

func (q *Queries) RetryWebhookDeliveryScoped(ctx context.Context, scope TenantScope, id string) (*domain.WebhookDelivery, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RetryWebhookDeliveryScoped")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("retry webhook delivery: %w", err)
	}

	args := sqlArgs{time.Now().UTC(), id, projectID}
	query := `
		UPDATE webhook_deliveries
		SET status = 'pending', attempts = 0, last_status_code = NULL, last_error = NULL, last_response_body = NULL,
			next_retry_at = $1, delivered_at = NULL, updated_at = NOW()
		WHERE id = $2 AND project_id = $3 AND status IN ('failed', 'dead') AND ` + stillSubscribed("$3") + `
		  AND ` + liveProject("$3") + inEnvironment(&args, "environment_id", environmentID) + `
		RETURNING id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts,
			last_status_code, last_error, next_retry_at, delivered_at, created_at, updated_at,
			event_trigger_id, subscription_id, payload, webhook_secret, project_id, waiting_for`

	d, err := scanWebhookDelivery(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, q.refusedDeliveryRetry(ctx, projectID, environmentID, id)
		}
		return nil, fmt.Errorf("retry webhook delivery: %w", err)
	}

	return d, nil
}

// stillSubscribed is the condition that the subscription of a delivery of project exists, or that the
// delivery has none. Without its subscription a delivery has no secret and would go out unsigned.
func stillSubscribed(project string) string {
	return `(webhook_deliveries.subscription_id IS NULL OR EXISTS (
			SELECT 1 FROM webhook_subscriptions s WHERE s.id = webhook_deliveries.subscription_id AND s.project_id = ` + project + `))`
}

// refusedDeliveryRetry names why a retry matched no row: the delivery is outside
// the project, or it is in it and not retriable, or its subscription is deleted.
func (q *Queries) refusedDeliveryRetry(ctx context.Context, projectID, environmentID, id string) error {
	var subscribed bool
	args := sqlArgs{id, projectID}
	err := q.db.QueryRow(ctx, `SELECT `+stillSubscribed("$2")+` FROM webhook_deliveries WHERE id = $1 AND project_id = $2
		AND `+liveProject("$2")+inEnvironment(&args, "environment_id", environmentID), args...).Scan(&subscribed)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrWebhookDeliveryNotFound
	}
	if err != nil {
		return fmt.Errorf("retry webhook delivery: %w", err)
	}
	if !subscribed {
		return ErrWebhookDeliveryUnsubscribed
	}
	return ErrWebhookDeliveryNotRetriable
}

// ListWebhookDeliveriesScoped lists the deliveries the scope can see, newest first.
func (q *Queries) ListWebhookDeliveriesScoped(ctx context.Context, scope TenantScope, status string, limit int, cursor *domain.PageCursor) ([]domain.WebhookDelivery, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWebhookDeliveriesScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list webhook deliveries: %w", err)
	}

	baseQuery := `SELECT wd.id, wd.run_id, wd.job_id, wd.webhook_url, wd.webhook_retry_policy, wd.status, wd.attempts, wd.max_attempts,
					 wd.last_status_code, wd.last_error, wd.next_retry_at, wd.delivered_at, wd.created_at, wd.updated_at,
					 wd.event_trigger_id, wd.subscription_id, wd.payload, wd.webhook_secret, wd.project_id, wd.waiting_for
				  FROM webhook_deliveries wd
				  LEFT JOIN jobs j ON wd.job_id = j.id
				  WHERE (j.project_id = $1 OR wd.project_id = $1) AND ` + liveProject("$1")
	args := sqlArgs{projectID}
	baseQuery += inEnvironment(&args, "wd.environment_id", environmentID)

	if status != "" {
		baseQuery += " AND wd.status = " + args.add(status)
	}

	baseQuery += keysetAfter(&args, cursor, "wd.created_at", "wd.id", newestFirst)
	baseQuery += keysetOrder("wd.created_at", "wd.id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, baseQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("list webhook deliveries: %w", err)
	}
	defer rows.Close()

	deliveries := make([]domain.WebhookDelivery, 0, limit)
	for rows.Next() {
		d, err := scanWebhookDelivery(rows)
		if err != nil {
			return nil, fmt.Errorf("list webhook deliveries scan: %w", err)
		}
		deliveries = append(deliveries, *d)
	}
	return deliveries, rows.Err()
}

func (q *Queries) ListPendingWebhookRetries(ctx context.Context) ([]domain.WebhookDelivery, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPendingWebhookRetries")
	defer span.End()

	query := `SELECT wd.id, wd.run_id, wd.job_id, wd.webhook_url, wd.webhook_retry_policy, wd.status, wd.attempts, wd.max_attempts,
					 wd.last_status_code, wd.last_error, wd.next_retry_at, wd.delivered_at, wd.created_at, wd.updated_at,
					 wd.event_trigger_id, wd.subscription_id, wd.payload, wd.webhook_secret, wd.project_id,
					 wd.project_id AS scope_project_id, COALESCE(org_ref_of(p.org_id), '')
			  FROM webhook_deliveries wd
			  LEFT JOIN projects p ON p.id = wd.project_id
			  WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL AND wd.next_retry_at <= NOW()
			    AND (wd.claim_token IS NULL OR wd.lease_expires_at IS NULL OR wd.lease_expires_at <= NOW())
			  ORDER BY wd.next_retry_at ASC
			  LIMIT 100`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list pending webhook retries: %w", err)
	}
	defer rows.Close()

	deliveries := make([]domain.WebhookDelivery, 0, 16)
	for rows.Next() {
		d, err := scanWebhookDeliveryWithOrg(rows)
		if err != nil {
			return nil, fmt.Errorf("list pending webhook retries scan: %w", err)
		}
		deliveries = append(deliveries, *d)
	}
	return deliveries, rows.Err()
}

func (q *Queries) ListPendingRunWebhookDeliveries(ctx context.Context) ([]domain.WebhookDelivery, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPendingRunWebhookDeliveries")
	defer span.End()

	query := `SELECT id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts,
					 last_status_code, last_error, next_retry_at, delivered_at, created_at, updated_at,
					 event_trigger_id, subscription_id, payload, webhook_secret, project_id, waiting_for
			  FROM webhook_deliveries
			  WHERE status = 'pending'
			    AND next_retry_at IS NOT NULL
			    AND next_retry_at <= NOW()
			    AND run_id IS NOT NULL
			    AND event_trigger_id IS NULL
			    AND (claim_token IS NULL OR lease_expires_at IS NULL OR lease_expires_at <= NOW())
			  ORDER BY next_retry_at ASC
			  LIMIT 100`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list pending run webhook deliveries: %w", err)
	}
	defer rows.Close()

	deliveries := make([]domain.WebhookDelivery, 0, 16)
	for rows.Next() {
		d, err := scanWebhookDelivery(rows)
		if err != nil {
			return nil, fmt.Errorf("list pending run webhook deliveries scan: %w", err)
		}
		deliveries = append(deliveries, *d)
	}
	return deliveries, rows.Err()
}

// DeleteOldWebhookDeliveries removes delivered, dead and canceled deliveries older than the given time.
func (q *Queries) DeleteOldWebhookDeliveries(ctx context.Context, before time.Time, limit int) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteOldWebhookDeliveries")
	defer span.End()

	if limit <= 0 {
		limit = 1000
	}

	// The oldest finished rows are read without a lock and locked in id order, the
	// order a claim takes its rows in, so this delete and a claim that holds some of
	// the same rows cannot wait on each other (specs/rowclaim).
	query := `
		WITH picked AS MATERIALIZED (
			SELECT id FROM webhook_deliveries
			WHERE status IN ('delivered', 'dead', 'canceled') AND created_at < $1
			ORDER BY created_at ASC
			LIMIT $2
		), locked AS MATERIALIZED (
			SELECT l.id
			FROM (SELECT id FROM picked ORDER BY id) p
			CROSS JOIN LATERAL (
				SELECT wd.id FROM webhook_deliveries wd
				WHERE wd.id = p.id AND wd.status || '' IN ('delivered', 'dead', 'canceled') AND wd.created_at < $1
				FOR UPDATE OF wd
			) l
		)
		DELETE FROM webhook_deliveries
		USING locked
		WHERE webhook_deliveries.id = locked.id`

	tag, err := q.db.Exec(ctx, query, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old webhook deliveries: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

func scanWebhookDelivery(scanner scanTarget) (*domain.WebhookDelivery, error) {
	var d domain.WebhookDelivery
	var lastError *string
	var runID *string
	var jobID *string
	var retryPolicy *string
	var eventTriggerID *string
	var subscriptionID *string
	var webhookSecret *string
	var payload []byte
	var waitingFor *string

	err := scanner.Scan(
		&d.ID, &runID, &jobID, &d.WebhookURL, &retryPolicy, &d.Status,
		&d.Attempts, &d.MaxAttempts, &d.LastStatusCode, &lastError,
		&d.NextRetryAt, &d.DeliveredAt, &d.CreatedAt, &d.UpdatedAt,
		&eventTriggerID, &subscriptionID, &payload, &webhookSecret, &d.ProjectID, &waitingFor,
	)
	if err != nil {
		return nil, err
	}
	d.WaitingFor = lo.FromPtr(waitingFor)
	if lastError != nil {
		d.LastError = *lastError
	}
	if runID != nil {
		d.RunID = *runID
	}
	if jobID != nil {
		d.JobID = *jobID
	}
	if retryPolicy != nil {
		d.RetryPolicy = *retryPolicy
	}
	if eventTriggerID != nil {
		d.EventTriggerID = *eventTriggerID
	}
	if subscriptionID != nil {
		d.SubscriptionID = *subscriptionID
	}
	if webhookSecret != nil {
		d.WebhookSecret = *webhookSecret
	}
	if len(payload) > 0 {
		d.Payload = append(json.RawMessage(nil), payload...)
	}
	return &d, nil
}

// scanWebhookDeliveryWithOrg scans a delivery row that includes two extra trailing
// columns: project_id and org_id (populated by ListPendingWebhookRetries).
func scanWebhookDeliveryWithOrg(scanner scanTarget) (*domain.WebhookDelivery, error) {
	var d domain.WebhookDelivery
	var lastError *string
	var runID *string
	var jobID *string
	var retryPolicy *string
	var eventTriggerID *string
	var subscriptionID *string
	var webhookSecret *string
	var payload []byte

	err := scanner.Scan(
		&d.ID, &runID, &jobID, &d.WebhookURL, &retryPolicy, &d.Status,
		&d.Attempts, &d.MaxAttempts, &d.LastStatusCode, &lastError,
		&d.NextRetryAt, &d.DeliveredAt, &d.CreatedAt, &d.UpdatedAt,
		&eventTriggerID, &subscriptionID, &payload, &webhookSecret, &d.ProjectID,
		&d.ProjectID, &d.OrgID,
	)
	if err != nil {
		return nil, err
	}
	if lastError != nil {
		d.LastError = *lastError
	}
	if runID != nil {
		d.RunID = *runID
	}
	if jobID != nil {
		d.JobID = *jobID
	}
	if retryPolicy != nil {
		d.RetryPolicy = *retryPolicy
	}
	if eventTriggerID != nil {
		d.EventTriggerID = *eventTriggerID
	}
	if subscriptionID != nil {
		d.SubscriptionID = *subscriptionID
	}
	if webhookSecret != nil {
		d.WebhookSecret = *webhookSecret
	}
	if len(payload) > 0 {
		d.Payload = append(json.RawMessage(nil), payload...)
	}
	return &d, nil
}

func scanClaimedWebhookDelivery(scanner scanTarget) (*domain.WebhookDelivery, error) {
	var d domain.WebhookDelivery
	var lastError *string
	var runID *string
	var jobID *string
	var retryPolicy *string
	var eventTriggerID *string
	var subscriptionID *string
	var webhookSecret *string
	var payload []byte
	var claimToken *string
	var eventID *string

	err := scanner.Scan(
		&d.ID, &runID, &jobID, &d.WebhookURL, &retryPolicy, &d.Status,
		&d.Attempts, &d.MaxAttempts, &d.LastStatusCode, &lastError,
		&d.NextRetryAt, &d.DeliveredAt, &d.CreatedAt, &d.UpdatedAt,
		&eventTriggerID, &subscriptionID, &payload, &webhookSecret, &d.ProjectID,
		&d.ProjectID, &d.OrgID, &claimToken, &d.LeaseExpiresAt, &d.EndpointHost, &d.FromHostWalk, &eventID, &d.Traceparent,
	)
	if err != nil {
		return nil, err
	}
	if lastError != nil {
		d.LastError = *lastError
	}
	if runID != nil {
		d.RunID = *runID
	}
	if jobID != nil {
		d.JobID = *jobID
	}
	if retryPolicy != nil {
		d.RetryPolicy = *retryPolicy
	}
	if eventTriggerID != nil {
		d.EventTriggerID = *eventTriggerID
	}
	if subscriptionID != nil {
		d.SubscriptionID = *subscriptionID
	}
	if webhookSecret != nil {
		d.WebhookSecret = *webhookSecret
	}
	if len(payload) > 0 {
		d.Payload = append(json.RawMessage(nil), payload...)
	}
	if claimToken != nil {
		d.ClaimToken = *claimToken
	}
	if eventID != nil {
		d.EventID = *eventID
	}
	return &d, nil
}

// ReplayWebhookDeliveryScoped creates a new delivery with the same payload as the original,
// announcing the same event.
func (q *Queries) ReplayWebhookDeliveryScoped(ctx context.Context, scope TenantScope, id string) (*domain.WebhookDelivery, error) {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("replay webhook delivery: %w", err)
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReplayWebhookDeliveryScoped")
	defer span.End()

	newID := domain.NewIDString()
	// The source row is project-scoped (in addition to RLS): both direct
	// (project_id) and job-based (job_id -> jobs.project_id) ownership are checked
	// so a delivery id from another tenant cannot be replayed.
	args := sqlArgs{newID, id, projectID}
	query := `
		INSERT INTO webhook_deliveries (
			id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts,
			next_retry_at, webhook_secret, payload, payload_size_bytes, event_type, event_trigger_id, subscription_id, project_id, event_id, environment_id
		)
		SELECT $1, run_id, job_id, webhook_url, webhook_retry_policy, 'pending', 0, max_attempts,
		       NOW(), webhook_secret, payload, payload_size_bytes, event_type, event_trigger_id, subscription_id, project_id, event_id, environment_id
		FROM webhook_deliveries
		WHERE id = $2
		  AND (project_id = $3 OR job_id IN (SELECT id FROM jobs WHERE project_id = $3))
		  AND ` + stillSubscribed("$3") + inEnvironment(&args, "environment_id", environmentID) + `
		RETURNING id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts,
		          last_status_code, last_error, next_retry_at, delivered_at, created_at, updated_at,
		          event_trigger_id, subscription_id, payload, webhook_secret, project_id, waiting_for`

	d, err := scanWebhookDelivery(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, q.refusedDeliveryReplay(ctx, projectID, environmentID, id)
		}
		return nil, fmt.Errorf("replay webhook delivery: %w", err)
	}
	return d, nil
}

// refusedDeliveryReplay names why a replay matched no row.
func (q *Queries) refusedDeliveryReplay(ctx context.Context, projectID, environmentID, id string) error {
	err := q.refusedDeliveryRetry(ctx, projectID, environmentID, id)
	if errors.Is(err, ErrWebhookDeliveryNotRetriable) {
		// It is in the project and has its subscription, so it went away in between.
		return ErrWebhookDeliveryNotFound
	}
	return err
}

// CountPendingWebhookDeliveries returns the number of deliveries that wait to be sent. Those that wait for
// a person are left out: they are the decision of a project and no backlog of the platform.
func (q *Queries) CountPendingWebhookDeliveries(ctx context.Context) (int64, error) {
	var count int64
	err := q.db.QueryRow(ctx,
		"SELECT COUNT(*) FROM webhook_deliveries WHERE status = 'pending' AND waiting_for IS NULL",
	).Scan(&count)
	return count, err
}

func (q *Queries) ResetStuckWebhookDeliveries(ctx context.Context) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResetStuckWebhookDeliveries")
	defer span.End()

	// The stuck rows are locked in id order before they are touched, as a claim
	// locks them, so a claim holding some of them cannot wait on this statement
	// while it waits on the claim (specs/rowclaim). A delivery that is overdue
	// because deliveries are paused is not stuck, and keeps its place in the order.
	query := `
		WITH stuck AS MATERIALIZED (
			SELECT id FROM webhook_deliveries
			WHERE status = 'pending' AND next_retry_at < NOW() - interval '5 minutes' AND NOT deliveries_paused()
		), locked AS MATERIALIZED (
			SELECT l.id
			FROM (SELECT id FROM stuck ORDER BY id) s
			CROSS JOIN LATERAL (
				SELECT wd.id FROM webhook_deliveries wd
				WHERE wd.id = s.id AND wd.status || '' = 'pending' AND wd.next_retry_at < NOW() - interval '5 minutes'
				FOR UPDATE OF wd
			) l
		)
		UPDATE webhook_deliveries SET next_retry_at = NOW()
		FROM locked
		WHERE webhook_deliveries.id = locked.id`

	tag, err := q.db.Exec(ctx, query)
	if err != nil {
		return 0, fmt.Errorf("reset stuck webhook deliveries: %w", err)
	}
	return tag.RowsAffected(), nil
}
