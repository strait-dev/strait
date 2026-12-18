package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
)

func (q *Queries) CreateNotificationChannel(ctx context.Context, ch *domain.NotificationChannel) error {
	q = q.forRecord(ctx, ch.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateNotificationChannel")
	defer span.End()

	if ch.ID == "" {
		ch.ID = domain.NewIDString()
	}

	configBytes := append([]byte(nil), ch.Config...)
	if q.secretEncryptionKey != "" && len(configBytes) > 0 {
		enc, encErr := q.secretEncryptor()
		if encErr != nil {
			return fmt.Errorf("create notification channel config encryptor: %w", encErr)
		}
		encrypted, encryptErr := enc.Encrypt(configBytes)
		if encryptErr != nil {
			return fmt.Errorf("encrypt notification channel config: %w", encryptErr)
		}
		configBytes = encrypted
	}

	query := `
		INSERT INTO notification_channels (id, project_id, channel_type, name, config, enabled, environment_id)
		VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7::text, '')::uuid)
		RETURNING created_at, updated_at`

	environmentID := callerEnvironment(ctx)
	err := q.db.QueryRow(
		ctx,
		query,
		ch.ID,
		ch.ProjectID,
		ch.ChannelType,
		ch.Name,
		configBytes,
		ch.Enabled,
		environmentID,
	).Scan(&ch.CreatedAt, &ch.UpdatedAt)
	if err != nil {
		return fmt.Errorf("create notification channel: %w", err)
	}
	ch.EnvironmentID = environmentID

	return nil
}

// CreateNotificationChannelWithProjectLimit serializes project-scoped channel
// quota enforcement with row creation.
func (q *Queries) CreateNotificationChannelWithProjectLimit(ctx context.Context, ch *domain.NotificationChannel, maxChannels int) error {
	q = q.forRecord(ctx, ch.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateNotificationChannelWithProjectLimit")
	defer span.End()

	if maxChannels < 0 {
		return q.CreateNotificationChannel(ctx, ch)
	}

	if _, ok := TxFromContext(ctx); ok {
		return q.createNotificationChannelWithProjectLimitLocked(ctx, ch, maxChannels)
	}
	if _, ok := q.db.(pgx.Tx); ok {
		return q.createNotificationChannelWithProjectLimitLocked(ctx, ch, maxChannels)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return q.createNotificationChannelWithProjectLimitLocked(ctx, ch, maxChannels)
	}

	return q.withTx(ctx, func(txq *Queries) error {
		return txq.createNotificationChannelWithProjectLimitLocked(ctx, ch, maxChannels)
	})
}

func (q *Queries) createNotificationChannelWithProjectLimitLocked(ctx context.Context, ch *domain.NotificationChannel, maxChannels int) error {
	if err := q.acquirePlanLimitLock(ctx, "notification_channel_limit:"+ch.ProjectID); err != nil {
		return err
	}

	count, err := q.CountNotificationChannelsByProject(ctx, ch.ProjectID)
	if err != nil {
		return fmt.Errorf("count notification channels before create: %w", err)
	}
	if count >= maxChannels {
		return ErrNotificationChannelLimitExceeded
	}

	return q.CreateNotificationChannel(ctx, ch)
}

// GetNotificationChannel reads the channel a queued delivery names, for the
// delivery worker. A request reads through GetNotificationChannelScoped.
func (q *Queries) GetNotificationChannel(ctx context.Context, id, projectID string) (*domain.NotificationChannel, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetNotificationChannel")
	defer span.End()

	return q.getNotificationChannel(ctx, id, projectID, "")
}

// GetNotificationChannelScoped reads one channel the scope can see.
func (q *Queries) GetNotificationChannelScoped(ctx context.Context, scope TenantScope, id string) (*domain.NotificationChannel, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetNotificationChannelScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get notification channel: %w", err)
	}
	return q.getNotificationChannel(ctx, id, projectID, environmentID)
}

func (q *Queries) getNotificationChannel(ctx context.Context, id, projectID, environmentID string) (*domain.NotificationChannel, error) {
	args := sqlArgs{id, projectID}
	query := `
		SELECT id, project_id, channel_type, name, config, enabled, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM notification_channels
		WHERE id = $1 AND project_id = $2` + inEnvironment(&args, "environment_id", environmentID)

	var ch domain.NotificationChannel
	err := q.db.QueryRow(ctx, query, args...).Scan(
		&ch.ID, &ch.ProjectID, &ch.ChannelType, &ch.Name,
		&ch.Config, &ch.Enabled, &ch.CreatedAt, &ch.UpdatedAt, &ch.EnvironmentID,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotificationChannelNotFound
		}
		return nil, fmt.Errorf("get notification channel: %w", err)
	}

	ch.Config = q.decryptNotificationConfig(ch.ID, ch.Config)

	return &ch, nil
}

// ListNotificationChannelsScoped lists the channels the scope can see, newest first.
func (q *Queries) ListNotificationChannelsScoped(ctx context.Context, scope TenantScope) ([]domain.NotificationChannel, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListNotificationChannelsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list notification channels: %w", err)
	}

	args := sqlArgs{projectID}
	query := `
		SELECT id, project_id, channel_type, name, config, enabled, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM notification_channels
		WHERE project_id = $1 AND ` + liveProject("$1") + inEnvironment(&args, "environment_id", environmentID) + `
		ORDER BY created_at DESC`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list notification channels: %w", err)
	}
	defer rows.Close()

	channels := make([]domain.NotificationChannel, 0, 32)
	for rows.Next() {
		var ch domain.NotificationChannel
		if err := rows.Scan(
			&ch.ID, &ch.ProjectID, &ch.ChannelType, &ch.Name,
			&ch.Config, &ch.Enabled, &ch.CreatedAt, &ch.UpdatedAt, &ch.EnvironmentID,
		); err != nil {
			return nil, fmt.Errorf("list notification channels scan: %w", err)
		}
		ch.Config = q.decryptNotificationConfig(ch.ID, ch.Config)
		channels = append(channels, ch)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list notification channels rows: %w", err)
	}

	return channels, nil
}

// ListEnabledNotificationChannelsScoped is ListEnabledNotificationChannels for the project of the scope.
func (q *Queries) ListEnabledNotificationChannelsScoped(ctx context.Context, scope ProjectScope) ([]domain.NotificationChannel, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEnabledNotificationChannelsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list enabled notification channels: %w", err)
	}
	return q.ListEnabledNotificationChannels(ctx, projectID)
}

func (q *Queries) ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEnabledNotificationChannels")
	defer span.End()

	query := `
		SELECT id, project_id, channel_type, name, config, enabled, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM notification_channels
		WHERE project_id = $1 AND enabled = true
		ORDER BY created_at DESC`

	rows, err := q.db.Query(ctx, query, projectID)
	if err != nil {
		return nil, fmt.Errorf("list enabled notification channels: %w", err)
	}
	defer rows.Close()

	channels := make([]domain.NotificationChannel, 0, 16)
	for rows.Next() {
		var ch domain.NotificationChannel
		if err := rows.Scan(
			&ch.ID, &ch.ProjectID, &ch.ChannelType, &ch.Name,
			&ch.Config, &ch.Enabled, &ch.CreatedAt, &ch.UpdatedAt, &ch.EnvironmentID,
		); err != nil {
			return nil, fmt.Errorf("list enabled notification channels scan: %w", err)
		}
		ch.Config = q.decryptNotificationConfig(ch.ID, ch.Config)
		channels = append(channels, ch)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list enabled notification channels rows: %w", err)
	}

	return channels, nil
}

// ListEnabledNotificationChannelsByProjectIDs fetches all enabled channels for
// multiple projects in a single query, returning them grouped by project_id.
// This eliminates N+1 queries in notification dispatch loops.
func (q *Queries) ListEnabledNotificationChannelsByProjectIDs(ctx context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEnabledNotificationChannelsByProjectIDs")
	defer span.End()

	if len(projectIDs) == 0 {
		return map[string][]domain.NotificationChannel{}, nil
	}

	query := `
		SELECT id, project_id, channel_type, name, config, enabled, created_at, updated_at, COALESCE(environment_id::text, '')
		FROM notification_channels
		WHERE project_id = ANY($1) AND enabled = true
		ORDER BY project_id, created_at DESC`

	rows, err := q.db.Query(ctx, query, projectIDs)
	if err != nil {
		return nil, fmt.Errorf("list enabled channels by project IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[string][]domain.NotificationChannel, len(projectIDs))
	for rows.Next() {
		var ch domain.NotificationChannel
		if err := rows.Scan(
			&ch.ID, &ch.ProjectID, &ch.ChannelType, &ch.Name,
			&ch.Config, &ch.Enabled, &ch.CreatedAt, &ch.UpdatedAt, &ch.EnvironmentID,
		); err != nil {
			return nil, fmt.Errorf("list enabled channels by project IDs scan: %w", err)
		}
		ch.Config = q.decryptNotificationConfig(ch.ID, ch.Config)
		result[ch.ProjectID] = append(result[ch.ProjectID], ch)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list enabled channels by project IDs rows: %w", err)
	}

	return result, nil
}

// UpdateNotificationChannelScoped writes the changeable fields of a channel the
// scope can see. The channel keeps its environment.
func (q *Queries) UpdateNotificationChannelScoped(ctx context.Context, scope TenantScope, ch *domain.NotificationChannel) error {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update notification channel: %w", err)
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateNotificationChannelScoped")
	defer span.End()

	configBytes := append([]byte(nil), ch.Config...)
	if q.secretEncryptionKey != "" && len(configBytes) > 0 {
		enc, encErr := q.secretEncryptor()
		if encErr != nil {
			return fmt.Errorf("update notification channel config encryptor: %w", encErr)
		}
		encrypted, encryptErr := enc.Encrypt(configBytes)
		if encryptErr != nil {
			return fmt.Errorf("encrypt notification channel config: %w", encryptErr)
		}
		configBytes = encrypted
	}

	args := sqlArgs{ch.ID, ch.Name, ch.ChannelType, configBytes, ch.Enabled, projectID}
	query := `
		UPDATE notification_channels
		SET name = $2, channel_type = $3, config = $4, enabled = $5, updated_at = NOW()
		WHERE id = $1 AND project_id = $6` + inEnvironment(&args, "environment_id", environmentID) + `
		RETURNING updated_at`

	err = q.db.QueryRow(ctx, query, args...).Scan(&ch.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotificationChannelNotFound
		}
		return fmt.Errorf("update notification channel: %w", err)
	}

	return nil
}

// DeleteNotificationChannelScoped removes a channel the scope can see.
func (q *Queries) DeleteNotificationChannelScoped(ctx context.Context, scope TenantScope, id string) error {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete notification channel: %w", err)
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteNotificationChannelScoped")
	defer span.End()

	args := sqlArgs{id, projectID}
	query := `DELETE FROM notification_channels WHERE id = $1 AND project_id = $2` + inEnvironment(&args, "environment_id", environmentID)
	tag, err := q.db.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("delete notification channel: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotificationChannelNotFound
	}

	return nil
}

func (q *Queries) CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error {
	q = q.forRecord(ctx, d.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateNotificationDelivery")
	defer span.End()

	if d.ID == "" {
		d.ID = domain.NewIDString()
	}

	query := `
		INSERT INTO notification_deliveries (id, channel_id, project_id, event_type, payload, status, max_attempts, next_retry_at, dedupe_key,
			environment_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, ''),
			(SELECT c.environment_id FROM notification_channels c WHERE c.id = $2))
		ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL AND dedupe_key <> '' DO NOTHING
		RETURNING created_at, updated_at`

	err := q.db.QueryRow(
		ctx,
		query,
		d.ID,
		d.ChannelID,
		d.ProjectID,
		d.EventType,
		d.Payload,
		d.Status,
		d.MaxAttempts,
		d.NextRetryAt,
		d.DedupeKey,
	).Scan(&d.CreatedAt, &d.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) && d.DedupeKey != "" {
			return nil
		}
		countNotificationDeliveryFailure(ctx)
		return fmt.Errorf("create notification delivery: %w", err)
	}

	return nil
}

// CreateNotificationDeliveries writes the delivery rows in one statement. It
// skips a row whose dedupe key is taken and fills each written row's timestamps
// in place, as CreateNotificationDelivery does. Every row names the same
// project so the statement runs under one project binding. On error the
// statement wrote no row, and the caller may retry the rows individually.
//
//nolint:gocognit,maintidx,gocyclo,cyclop // one query path with per-row scanning
func (q *Queries) CreateNotificationDeliveries(ctx context.Context, deliveries []*domain.NotificationDelivery) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateNotificationDeliveries")
	defer span.End()

	n := len(deliveries)
	if n == 0 {
		return nil
	}
	for i, d := range deliveries {
		if d == nil {
			return fmt.Errorf("create notification deliveries: row %d is nil", i)
		}
	}
	projectID := deliveries[0].ProjectID
	for _, d := range deliveries {
		if d.ProjectID != projectID {
			return errors.New("create notification deliveries: rows name more than one project")
		}
		if d.ID == "" {
			d.ID = domain.NewIDString()
		}
	}
	q = q.forRecord(ctx, deliveries[0].ProjectID)

	var (
		ids, channels, projects = make([]string, n), make([]string, n), make([]string, n)
		eventTypes, payloads    = make([]string, n), make([]string, n)
		statuses, dedupeKeys    = make([]string, n), make([]string, n)
		maxAttempts             = make([]int, n)
		nextRetries             = make([]*time.Time, n)
	)
	for i, d := range deliveries {
		ids[i], channels[i], projects[i] = d.ID, d.ChannelID, d.ProjectID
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
		ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL AND dedupe_key <> '' DO NOTHING
		RETURNING id, created_at, updated_at`

	rows, err := q.db.Query(ctx, query,
		ids, channels, projects, eventTypes, payloads, statuses, maxAttempts, nextRetries, dedupeKeys,
	)
	if err != nil {
		// The row failures are counted by the per-row fallback, when the caller
		// uses it, and counting the batch error as well would double count them.
		return fmt.Errorf("create notification deliveries: %w", err)
	}
	defer rows.Close()

	byID := make(map[string]*domain.NotificationDelivery, n)
	for _, d := range deliveries {
		byID[d.ID] = d
	}
	for rows.Next() {
		var (
			id                   string
			createdAt, updatedAt time.Time
		)
		if err := rows.Scan(&id, &createdAt, &updatedAt); err != nil {
			return fmt.Errorf("create notification deliveries scan: %w", err)
		}
		if d, ok := byID[id]; ok {
			d.CreatedAt, d.UpdatedAt = createdAt, updatedAt
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("create notification deliveries rows: %w", err)
	}

	return nil
}

func scanNotificationDelivery(scanner scanTarget, includeClaimFields bool) (*domain.NotificationDelivery, error) {
	var d domain.NotificationDelivery
	var lastError *string

	if includeClaimFields {
		if err := scanner.Scan(
			&d.ID, &d.ChannelID, &d.ProjectID, &d.EventType, &d.Payload,
			&d.Status, &d.Attempts, &d.MaxAttempts,
			&lastError, &d.NextRetryAt, &d.DeliveredAt, &d.ClaimToken, &d.LeaseExpiry, &d.CreatedAt, &d.UpdatedAt, &d.Traceparent,
		); err != nil {
			return nil, err
		}
	} else {
		if err := scanner.Scan(
			&d.ID, &d.ChannelID, &d.ProjectID, &d.EventType, &d.Payload,
			&d.Status, &d.Attempts, &d.MaxAttempts,
			&lastError, &d.NextRetryAt, &d.DeliveredAt, &d.CreatedAt, &d.UpdatedAt,
		); err != nil {
			return nil, err
		}
	}

	if lastError != nil {
		d.LastError = *lastError
	}

	return &d, nil
}

// NotificationRoom is how many deliveries a worker can send now. Sending holds how
// many it already sends to each channel, and a claim takes a channel's share up to
// PerChannel with them. A PerChannel of zero is no share: one channel may take all.
type NotificationRoom struct {
	Total      int
	PerChannel int
	Sending    map[string]int
}

func (r NotificationRoom) perChannel() int64 {
	if r.PerChannel <= 0 {
		return math.MaxInt64
	}
	return int64(r.PerChannel)
}

// notificationEventIDPattern finds the id of the outbox event in the dedupe key of a delivery,
// "event:<event id>:<channel id>". A key of another form has none.
const notificationEventIDPattern = `'^event:([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}):'`

//nolint:maintidx // One claim statement and its rows.
func (q *Queries) ClaimPendingNotificationDeliveries(ctx context.Context, room NotificationRoom, leaseDuration time.Duration) ([]domain.NotificationDelivery, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimPendingNotificationDeliveries")
	defer span.End()

	beginner, ok := q.db.(TxBeginner)
	if !ok {
		return nil, errors.New("claim pending notification deliveries: db does not support transactions")
	}

	tx, err := beginner.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("claim pending notification deliveries: begin tx: %w", err)
	}
	defer rollbackTx(ctx, tx)

	claimToken := domain.NewIDString()
	leaseExpiry := time.Now().UTC().Add(leaseDuration)

	// The oldest due rows are read without a lock, locked in key order and
	// checked again, so a row another node took in between is left out and no
	// two claims wait on each other in a cycle. The model is specs/rowclaim.
	// A channel with no room is left out before the limit is applied, and so is
	// what another has beyond its room, so neither hides the rows behind it.
	// While an operator has paused deliveries nothing is claimed, so what waits
	// uses no attempt and goes out when the pause is lifted.
	query := `
		WITH sending AS MATERIALIZED (
			SELECT * FROM unnest($4::uuid[], $5::bigint[]) AS s(channel_id, sends)
		), due AS (
			SELECT n.id, n.created_at, $6 - COALESCE(s.sends, 0) AS room,
			       row_number() OVER (PARTITION BY n.channel_id ORDER BY n.created_at, n.id) AS place
			FROM notification_deliveries n
			LEFT JOIN sending s ON s.channel_id = n.channel_id
			WHERE ((
				n.status = 'pending'
				AND (n.next_retry_at IS NULL OR n.next_retry_at <= NOW())
			) OR (
				n.status = 'processing'
				AND n.lease_expires_at IS NOT NULL
				AND n.lease_expires_at <= NOW()
			)) AND COALESCE(s.sends, 0) < $6 AND NOT deliveries_paused()
		), picked AS MATERIALIZED (
			SELECT id
			FROM due
			WHERE place <= room
			ORDER BY created_at ASC
			LIMIT $1
		), claimable AS MATERIALIZED (
			SELECT l.id
			FROM (SELECT id FROM picked ORDER BY id) p
			CROSS JOIN LATERAL (
				SELECT n.id FROM notification_deliveries n
				WHERE n.id = p.id
				  AND ((n.status = 'pending' AND (n.next_retry_at IS NULL OR n.next_retry_at <= NOW()))
				    OR (n.status = 'processing' AND n.lease_expires_at IS NOT NULL AND n.lease_expires_at <= NOW()))
				FOR UPDATE OF n
			) l
		)
		UPDATE notification_deliveries d
		SET status = 'processing',
		    claim_token = $2,
		    lease_expires_at = $3,
		    updated_at = NOW()
		FROM claimable
		WHERE d.id = claimable.id
		  AND ((d.status = 'pending' AND (d.next_retry_at IS NULL OR d.next_retry_at <= NOW()))
		    OR (d.status = 'processing' AND d.lease_expires_at IS NOT NULL AND d.lease_expires_at <= NOW()))
		RETURNING d.id, d.channel_id, d.project_id, d.event_type, d.payload, d.status, d.attempts, d.max_attempts,
		          d.last_error, d.next_retry_at, d.delivered_at, d.claim_token, d.lease_expires_at, d.created_at, d.updated_at,
		          COALESCE((SELECT o.trace_context FROM event_outbox o
		                    WHERE o.id = substring(d.dedupe_key FROM ` + notificationEventIDPattern + `)::uuid), '')`

	channels := lo.Keys(room.Sending)
	sends := lo.Map(channels, func(id string, _ int) int64 { return int64(room.Sending[id]) })
	rows, err := tx.Query(ctx, query, room.Total, claimToken, leaseExpiry, channels, sends, room.perChannel())
	if err != nil {
		return nil, fmt.Errorf("claim pending notification deliveries: %w", err)
	}
	defer rows.Close()

	deliveries := make([]domain.NotificationDelivery, 0, room.Total)
	for rows.Next() {
		d, err := scanNotificationDelivery(rows, true)
		if err != nil {
			return nil, fmt.Errorf("claim pending notification deliveries scan: %w", err)
		}
		deliveries = append(deliveries, *d)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim pending notification deliveries rows: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("claim pending notification deliveries: commit tx: %w", err)
	}

	return deliveries, nil
}

func (q *Queries) UpdateClaimedNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateClaimedNotificationDelivery")
	defer span.End()

	query := `
		UPDATE notification_deliveries
		SET status = $3,
		    attempts = $4,
		    last_error = $5,
		    next_retry_at = $6,
		    delivered_at = $7,
		    claim_token = NULL,
		    lease_expires_at = NULL,
		    updated_at = NOW()
		WHERE id = $1 AND claim_token = $2`

	tag, err := q.db.Exec(ctx, query, d.ID, d.ClaimToken, d.Status, d.Attempts, d.LastError, d.NextRetryAt, d.DeliveredAt)
	if err != nil {
		return false, fmt.Errorf("update claimed notification delivery: %w", err)
	}

	return tag.RowsAffected() > 0, nil
}

// ListNotificationDeliveriesScoped lists the deliveries of the project, newest first.
func (q *Queries) ListNotificationDeliveriesScoped(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.NotificationDelivery, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListNotificationDeliveriesScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list notification deliveries: %w", err)
	}

	args := sqlArgs{projectID}
	query := `
		SELECT id, channel_id, project_id, event_type, payload, status, attempts, max_attempts,
		       last_error, next_retry_at, delivered_at, created_at, updated_at
		FROM notification_deliveries
		WHERE project_id = $1 AND ` + liveProject("$1") +
		inEnvironment(&args, "environment_id", environmentID) +
		keysetAfter(&args, cursor, "created_at", "id", newestFirst) +
		keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list notification deliveries: %w", err)
	}
	defer rows.Close()

	deliveries := make([]domain.NotificationDelivery, 0, limit)
	for rows.Next() {
		d, err := scanNotificationDelivery(rows, false)
		if err != nil {
			return nil, fmt.Errorf("list notification deliveries scan: %w", err)
		}
		deliveries = append(deliveries, *d)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list notification deliveries rows: %w", err)
	}

	return deliveries, nil
}

func (q *Queries) decryptNotificationConfig(channelID string, config []byte) []byte {
	if len(config) == 0 || q.secretEncryptionKey == "" {
		return append([]byte(nil), config...)
	}
	enc, encErr := q.secretEncryptor()
	if encErr != nil {
		slog.Warn("failed to create encryptor for notification config decryption", "channel_id", channelID, "error", encErr)
		return config
	}
	decrypted, decErr := enc.Decrypt(config)
	if decErr != nil {
		slog.Warn("failed to decrypt notification config, returning raw bytes", "channel_id", channelID, "error", decErr)
		return append([]byte(nil), config...)
	}
	return decrypted
}

// countNotificationDeliveryFailure counts a delivery row that could not be queued. The insert
// counts it because every module that queues a notification goes through it, and a row that was
// never written has no delivery status to show.
func countNotificationDeliveryFailure(ctx context.Context) {
	counter, err := otel.Meter("strait").Int64Counter(
		"strait_notification_delivery_failures_total",
		metric.WithDescription("Total notification delivery creation failures"),
		metric.WithUnit("1"),
	)
	if err != nil {
		slog.Warn("create notification delivery failures counter", "error", err)
		return
	}
	counter.Add(ctx, 1)
}
