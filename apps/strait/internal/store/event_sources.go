package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

var (
	ErrEventSourceNotFound       = errors.New("event source not found")
	ErrEventSubscriptionNotFound = errors.New("event subscription not found")
)

const eventSourceColumns = `id, project_id, name, description, schema, enabled, created_at, updated_at,
	signature_header, signature_algorithm, signature_secret_enc`

func scanEventSource(scanner interface {
	Scan(dest ...any) error
},
) (*domain.EventSource, error) {
	var src domain.EventSource
	var sigHeader *string
	var sigAlgorithm *string
	err := scanner.Scan(
		&src.ID, &src.ProjectID, &src.Name, &src.Description, &src.Schema,
		&src.Enabled, &src.CreatedAt, &src.UpdatedAt,
		&sigHeader, &sigAlgorithm, &src.SignatureSecretEnc,
	)
	if err != nil {
		return nil, err
	}
	if sigHeader != nil {
		src.SignatureHeader = *sigHeader
	}
	if sigAlgorithm != nil {
		src.SignatureAlgorithm = *sigAlgorithm
	}
	return &src, nil
}

func (q *Queries) CreateEventSource(ctx context.Context, src *domain.EventSource) error {
	q = q.forRecord(ctx, src.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateEventSource")
	defer span.End()

	if src.ID == "" {
		src.ID = uuid.Must(uuid.NewV7()).String()
	}

	err := q.db.QueryRow(ctx, `
		INSERT INTO event_sources (id, project_id, name, description, schema, enabled,
		                          signature_header, signature_algorithm, signature_secret_enc)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		RETURNING created_at, updated_at
	`, src.ID, src.ProjectID, src.Name, src.Description, src.Schema, src.Enabled,
		nilIfEmpty(src.SignatureHeader), nilIfEmpty(src.SignatureAlgorithm), src.SignatureSecretEnc,
	).Scan(&src.CreatedAt, &src.UpdatedAt)
	if err != nil {
		return fmt.Errorf("create event source: %w", err)
	}
	return nil
}

// GetEventSourceScoped reads a source of the project. A source of another project is not found.
func (q *Queries) GetEventSourceScoped(ctx context.Context, scope ProjectScope, sourceID string) (*domain.EventSource, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventSourceScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get event source: %w", err)
	}

	src, err := scanEventSource(q.db.QueryRow(ctx,
		`SELECT `+eventSourceColumns+` FROM event_sources WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"),
		sourceID, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrEventSourceNotFound
		}
		return nil, fmt.Errorf("get event source: %w", err)
	}
	return src, nil
}

// GetEventSourceByNameScoped reads the source of the project that has the name.
func (q *Queries) GetEventSourceByNameScoped(ctx context.Context, scope ProjectScope, name string) (*domain.EventSource, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventSourceByNameScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get event source by name: %w", err)
	}

	src, err := scanEventSource(q.db.QueryRow(ctx,
		`SELECT `+eventSourceColumns+` FROM event_sources WHERE project_id = $1 AND `+liveProject("$1")+` AND name = $2`,
		projectID, name))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrEventSourceNotFound
		}
		return nil, fmt.Errorf("get event source by name: %w", err)
	}
	return src, nil
}

// ListEventSourcesScoped lists the sources of the project, newest first.
func (q *Queries) ListEventSourcesScoped(ctx context.Context, scope ProjectScope) ([]domain.EventSource, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventSourcesScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list event sources: %w", err)
	}

	rows, err := q.db.Query(ctx,
		`SELECT `+eventSourceColumns+` FROM event_sources WHERE project_id = $1 AND `+liveProject("$1")+` ORDER BY created_at DESC`,
		projectID)
	if err != nil {
		return nil, fmt.Errorf("list event sources: %w", err)
	}
	defer rows.Close()

	sources := make([]domain.EventSource, 0)
	for rows.Next() {
		src, scanErr := scanEventSource(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list event sources scan: %w", scanErr)
		}
		sources = append(sources, *src)
	}
	return sources, rows.Err()
}

func (q *Queries) UpdateEventSource(ctx context.Context, sourceID, projectID string, patch map[string]any) error {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateEventSource")
	defer span.End()

	//nolint:goconst // SEC-066 reads the allowlist keys as literals.
	allowedColumns := map[string]struct{}{
		"name":                 {},
		"description":          {},
		"schema":               {},
		"enabled":              {},
		"signature_header":     {},
		"signature_algorithm":  {},
		"signature_secret_enc": {},
		"updated_at":           {},
	}

	patch["updated_at"] = time.Now()
	setClauses := make([]string, 0, len(patch))
	args := make([]any, 0, 2+len(patch))
	args = append(args, sourceID, projectID)
	param := 3
	for k, v := range patch {
		if _, ok := allowedColumns[k]; !ok {
			return &domain.FieldError{Field: k}
		}
		setClauses = append(setClauses, fmt.Sprintf("%s = $%d", k, param))
		args = append(args, v)
		param++
	}

	query := fmt.Sprintf("UPDATE event_sources SET %s WHERE id = $1 AND project_id = $2",
		strings.Join(setClauses, ", "))
	result, err := q.db.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("update event source: %w", err)
	}
	if result.RowsAffected() == 0 {
		return ErrEventSourceNotFound
	}
	return nil
}

func (q *Queries) DeleteEventSource(ctx context.Context, sourceID, projectID string) error {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteEventSource")
	defer span.End()

	result, err := q.db.Exec(ctx, `
		DELETE FROM event_sources WHERE id = $1 AND project_id = $2
	`, sourceID, projectID)
	if err != nil {
		return fmt.Errorf("delete event source: %w", err)
	}
	if result.RowsAffected() == 0 {
		return ErrEventSourceNotFound
	}
	return nil
}

func (q *Queries) CreateEventSubscription(ctx context.Context, sub *domain.EventSubscription) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateEventSubscription")
	defer span.End()

	if sub.ID == "" {
		sub.ID = uuid.Must(uuid.NewV7()).String()
	}

	err := q.db.QueryRow(ctx, `
		INSERT INTO event_subscriptions (id, source_id, target_type, target_id, filter_expr, enabled, created_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING created_at
	`, sub.ID, sub.SourceID, sub.TargetType, sub.TargetID, sub.FilterExpr, sub.Enabled, sub.CreatedBy,
	).Scan(&sub.CreatedAt)
	if err != nil {
		return fmt.Errorf("create event subscription: %w", err)
	}
	return nil
}

func (q *Queries) ListEventSubscriptionsBySource(ctx context.Context, scope ProjectScope, sourceID string) ([]domain.EventSubscription, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventSubscriptionsBySource")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list event subscriptions: %w", err)
	}

	rows, err := q.db.Query(ctx, `
		SELECT sub.id, sub.source_id, sub.target_type, sub.target_id, sub.filter_expr, sub.enabled, sub.created_by, sub.created_at
		FROM event_subscriptions sub JOIN event_sources src ON src.id = sub.source_id
		WHERE sub.source_id = $1 AND src.project_id = $2 AND `+liveProject("$2")+`
		ORDER BY sub.created_at DESC`, sourceID, projectID)
	if err != nil {
		return nil, fmt.Errorf("list event subscriptions: %w", err)
	}
	defer rows.Close()

	subs := make([]domain.EventSubscription, 0)
	for rows.Next() {
		var sub domain.EventSubscription
		if err := rows.Scan(&sub.ID, &sub.SourceID, &sub.TargetType, &sub.TargetID,
			&sub.FilterExpr, &sub.Enabled, &sub.CreatedBy, &sub.CreatedAt); err != nil {
			return nil, fmt.Errorf("list event subscriptions scan: %w", err)
		}
		subs = append(subs, sub)
	}
	return subs, rows.Err()
}

func (q *Queries) GetEventSubscription(ctx context.Context, scope ProjectScope, subID string) (*domain.EventSubscription, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventSubscription")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get event subscription: %w", err)
	}

	var sub domain.EventSubscription
	err = q.db.QueryRow(ctx, `
		SELECT sub.id, sub.source_id, sub.target_type, sub.target_id, sub.filter_expr, sub.enabled, sub.created_by, sub.created_at
		FROM event_subscriptions sub JOIN event_sources src ON src.id = sub.source_id
		WHERE sub.id = $1 AND src.project_id = $2 AND `+liveProject("$2"), subID, projectID).Scan(&sub.ID, &sub.SourceID, &sub.TargetType, &sub.TargetID,
		&sub.FilterExpr, &sub.Enabled, &sub.CreatedBy, &sub.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrEventSubscriptionNotFound
		}
		return nil, fmt.Errorf("get event subscription: %w", err)
	}
	return &sub, nil
}

func (q *Queries) DeleteEventSubscription(ctx context.Context, scope ProjectScope, subID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteEventSubscription")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete event subscription: %w", err)
	}

	result, err := q.db.Exec(ctx, `
		DELETE FROM event_subscriptions sub USING event_sources src
		WHERE sub.id = $1 AND src.id = sub.source_id AND src.project_id = $2
		  AND `+liveProject("$2"), subID, projectID)
	if err != nil {
		return fmt.Errorf("delete event subscription: %w", err)
	}
	if result.RowsAffected() == 0 {
		return ErrEventSubscriptionNotFound
	}
	return nil
}
