package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// maxWaitingWebhookURLs bounds the URLs one read of the review lists. The oldest come first, and
// approving one makes room for the next.
const maxWaitingWebhookURLs = 100

// webhookURLReviewID is the id of the review of one URL of one project, a UUID of version 8 (RFC 9562): the first 16 bytes
// of the SHA-256 of the two, with the bits of the version and the variant set. An approval names the URL by it, and
// finds the URL again only among the waiting deliveries of its own project.
const webhookURLReviewID = `(
	SELECT encode(set_byte(set_byte(h, 6, (get_byte(h, 6) & 15) | 128), 8, (get_byte(h, 8) & 63) | 128), 'hex')::uuid
	FROM (SELECT substr(sha256(uuid_send(project_id) || convert_to(webhook_url, 'UTF8')), 1, 16) AS h) named)`

// GetWebhookURLReview returns whether the project reviews new webhook URLs, and the URLs that have
// deliveries waiting for an approval.
func (q *Queries) GetWebhookURLReview(ctx context.Context, scope ProjectScope) (*domain.WebhookURLReview, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWebhookURLReview")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get webhook url review: %w", err)
	}
	review := &domain.WebhookURLReview{}
	err = q.db.QueryRow(ctx, `SELECT enabled_at, enabled_by FROM webhook_url_reviews WHERE project_id = $1`, projectID).
		Scan(&review.EnabledAt, &review.EnabledBy)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("get webhook url review: %w", err)
	}
	review.Enabled = err == nil

	if review.Waiting, err = q.listWaitingWebhookURLs(ctx, projectID, maxWaitingWebhookURLs, nil); err != nil {
		return nil, err
	}
	return review, nil
}

// ListWaitingWebhookURLs returns a page of the URLs that have deliveries waiting for an approval. The URL that
// waits longest comes first, so a cursor is its OldestAt and its ID.
func (q *Queries) ListWaitingWebhookURLs(ctx context.Context, scope ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.WaitingWebhookURL, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWaitingWebhookURLs")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list waiting webhook urls: %w", err)
	}
	return q.listWaitingWebhookURLs(ctx, projectID, limit, cursor)
}

func (q *Queries) listWaitingWebhookURLs(ctx context.Context, projectID string, limit int, cursor *domain.PageCursor) ([]domain.WaitingWebhookURL, error) {
	args := sqlArgs{projectID}
	rows, err := q.db.Query(ctx, `
		SELECT id::text, webhook_url, deliveries, oldest_at, oldest_delivery_id
		FROM (
			SELECT `+webhookURLReviewID+` AS id, webhook_url, deliveries, oldest_at, oldest_delivery_id
			FROM (
				SELECT project_id, webhook_url, count(*) AS deliveries, min(created_at) AS oldest_at,
				       (array_agg(id ORDER BY created_at, id))[1] AS oldest_delivery_id
				FROM webhook_deliveries
				WHERE project_id = $1 AND waiting_for IS NOT NULL AND `+liveProject("$1")+`
				GROUP BY project_id, webhook_url
			) urls
		) waiting
		WHERE true`+keysetAfter(&args, cursor, "oldest_at", "id", oldestFirst)+
		keysetOrder("oldest_at", "id", oldestFirst)+" LIMIT "+args.add(limit), args...)
	if err != nil {
		return nil, fmt.Errorf("list waiting webhook urls: %w", err)
	}
	urls, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.WaitingWebhookURL, error) {
		var url domain.WaitingWebhookURL
		err := row.Scan(&url.ID, &url.WebhookURL, &url.Deliveries, &url.OldestAt, &url.OldestDeliveryID)
		return url, err
	})
	if err != nil {
		return nil, fmt.Errorf("list waiting webhook urls: %w", err)
	}
	return urls, nil
}

// SetWebhookURLReview turns the review of new webhook URLs on or off. It reports false, and changes
// nothing, when the project already has that setting.
//
// Turning it on approves every URL in use in the same transaction, so nothing that was sent before
// starts to wait. Turning it off forgets the approvals and lets the deliveries that wait go.
func (q *Queries) SetWebhookURLReview(ctx context.Context, scope ProjectScope, enabled bool, by string) (changed bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetWebhookURLReview")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("set webhook url review: %w", err)
	}
	err = q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		if err := q.requireWritableProject(ctx, projectID); err != nil {
			return err
		}
		if enabled {
			changed, err = q.startWebhookURLReview(ctx, projectID, by)
		} else {
			changed, err = q.endWebhookURLReview(ctx, projectID)
		}
		return err
	})
	if err != nil {
		return false, fmt.Errorf("set webhook url review: %w", err)
	}
	return changed, nil
}

func (q *Queries) startWebhookURLReview(ctx context.Context, projectID, by string) (bool, error) {
	tag, err := q.db.Exec(ctx, `
		INSERT INTO webhook_url_reviews (project_id, enabled_by) VALUES ($1, $2)
		ON CONFLICT (project_id) DO NOTHING`, projectID, by)
	if err != nil {
		return false, fmt.Errorf("turn the review on: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	// Every version of a job and of a pipeline counts as in use: a run that is under way keeps the
	// version it started with. A URL that is added while this runs is not seen here and waits.
	if _, err := q.db.Exec(ctx, `
		INSERT INTO webhook_url_approvals (project_id, url_hash, approved_by)
		SELECT DISTINCT $1::uuid, webhook_url_hash(u.url), $2
		FROM (
			SELECT webhook_url AS url FROM webhook_subscriptions WHERE project_id = $1
			UNION ALL
			SELECT webhook_url FROM jobs WHERE project_id = $1
			UNION ALL
			SELECT webhook_url FROM job_versions WHERE project_id = $1
			UNION ALL
			SELECT notify_url FROM run_waits WHERE project_id = $1 AND status = 'waiting'
			UNION ALL
			SELECT webhook_url FROM webhook_deliveries WHERE project_id = $1 AND status = 'pending'
			UNION ALL
			SELECT step.url #>> '{}'
			FROM (
				SELECT definition FROM pipeline_versions WHERE project_id = $1
				UNION ALL
				SELECT draft_definition FROM pipelines WHERE project_id = $1 AND draft_definition IS NOT NULL
			) d
			CROSS JOIN LATERAL jsonb_path_query(d.definition, 'strict $.**.event_notify_url', '{}', true) AS step(url)
		) u
		WHERE u.url <> ''
		ON CONFLICT (project_id, url_hash) DO NOTHING`, projectID, by); err != nil {
		return false, fmt.Errorf("approve the urls in use: %w", err)
	}
	return true, nil
}

func (q *Queries) endWebhookURLReview(ctx context.Context, projectID string) (bool, error) {
	// The row lock makes two changes of the setting take turns.
	var enabled int
	err := q.db.QueryRow(ctx, `SELECT 1 FROM webhook_url_reviews WHERE project_id = $1 FOR UPDATE`, projectID).Scan(&enabled)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lock the review: %w", err)
	}
	err = q.releaseWaitingWebhooks(ctx, projectID, nil, func() error {
		if _, err := q.db.Exec(ctx, `DELETE FROM webhook_url_approvals WHERE project_id = $1`, projectID); err != nil {
			return fmt.Errorf("forget the approvals: %w", err)
		}
		if _, err := q.db.Exec(ctx, `DELETE FROM webhook_url_reviews WHERE project_id = $1`, projectID); err != nil {
			return fmt.Errorf("turn the review off: %w", err)
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return true, nil
}

// ApproveWebhookURL approves a URL that has deliveries waiting, named by its id in
// GetWebhookURLReview, and makes those deliveries due. A URL nothing waits for is
// ErrWebhookURLNotWaiting: the delete of a subscription cancels what waited for its URL.
func (q *Queries) ApproveWebhookURL(ctx context.Context, scope ProjectScope, id, by string) (*domain.ApprovedWebhookURL, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ApproveWebhookURL")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("approve webhook url: %w", err)
	}
	if uuid.Validate(id) != nil {
		return nil, ErrWebhookURLNotWaiting
	}
	approved := &domain.ApprovedWebhookURL{ID: id}
	err = q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		if err := q.requireWritableProject(ctx, projectID); err != nil {
			return err
		}
		err := q.db.QueryRow(ctx, `
			SELECT webhook_url FROM webhook_deliveries
			WHERE project_id = $1 AND waiting_for IS NOT NULL AND `+webhookURLReviewID+` = $2
			ORDER BY created_at LIMIT 1`, projectID, id).Scan(&approved.WebhookURL)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrWebhookURLNotWaiting
		}
		if err != nil {
			return fmt.Errorf("find the url: %w", err)
		}
		return q.releaseWaitingWebhooks(ctx, projectID, &approved.WebhookURL, func() error {
			return q.db.QueryRow(ctx, `
				INSERT INTO webhook_url_approvals AS a (project_id, url_hash, approved_by) VALUES ($1, webhook_url_hash($2), $3)
				ON CONFLICT (project_id, url_hash) DO UPDATE SET approved_by = a.approved_by
				RETURNING approved_at`, projectID, approved.WebhookURL, by).Scan(&approved.ApprovedAt)
		})
	})
	if err != nil {
		return nil, fmt.Errorf("approve webhook url: %w", err)
	}
	return approved, nil
}

// releaseWaitingWebhooks makes the waiting deliveries of the project due, or those to one URL, and
// runs decide, which writes the decision that lets later ones through. The caller commits soon after.
//
// A delivery that has to wait is written under the shared side of the project's review lock. The
// first pass takes no lock, so a long backlog holds nobody up. The second runs under the exclusive
// side, where no such write is open, and finds what was written since (specs/webhookreview).
func (q *Queries) releaseWaitingWebhooks(ctx context.Context, projectID string, url *string, decide func() error) error {
	if err := q.releaseWaitingWebhooksOnce(ctx, projectID, url); err != nil {
		return err
	}
	if err := q.lockWebhookURLReview(ctx, projectID); err != nil {
		return err
	}
	if err := decide(); err != nil {
		return err
	}
	return q.releaseWaitingWebhooksOnce(ctx, projectID, url)
}

// releaseWaitingWebhooksOnce locks its rows in id order, as a claim does (specs/rowclaim).
func (q *Queries) releaseWaitingWebhooksOnce(ctx context.Context, projectID string, url *string) error {
	if _, err := q.db.Exec(ctx, `
		WITH waiting AS MATERIALIZED (
			SELECT id FROM webhook_deliveries
			WHERE project_id = $1 AND waiting_for IS NOT NULL AND ($2::text IS NULL OR webhook_url = $2)
		), locked AS MATERIALIZED (
			SELECT l.id
			FROM (SELECT id FROM waiting ORDER BY id) w
			CROSS JOIN LATERAL (
				SELECT wd.id FROM webhook_deliveries wd
				WHERE wd.id = w.id AND wd.waiting_for IS NOT NULL
				FOR UPDATE OF wd
			) l
		)
		UPDATE webhook_deliveries SET next_retry_at = NOW(), waiting_for = NULL, updated_at = NOW()
		FROM locked
		WHERE webhook_deliveries.id = locked.id`, projectID, url); err != nil {
		return fmt.Errorf("release waiting webhook deliveries: %w", err)
	}
	return nil
}

// lockWebhookURLReview takes the exclusive side of the project's review lock. It asks again and again
// and never queues for it: a queued exclusive request would hold up every later writer, the relay of
// all projects among them, until the writers before it commit.
func (q *Queries) lockWebhookURLReview(ctx context.Context, projectID string) error {
	ticker := time.NewTicker(lockPollInterval)
	defer ticker.Stop()
	for {
		var locked bool
		if err := q.db.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(webhook_url_review_lock_key($1))`, projectID).Scan(&locked); err != nil {
			return fmt.Errorf("lock webhook url review: %w", err)
		}
		if locked {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("lock webhook url review: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
