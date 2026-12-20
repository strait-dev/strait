package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

var (
	// ErrEventSubscriptionDuplicate means the source already has a subscription for the target.
	ErrEventSubscriptionDuplicate = errors.New("the event source already starts this target")
	// ErrEventSubscriptionTarget means the scope holds no such target.
	ErrEventSubscriptionTarget = errors.New("event subscription target not found")
)

// EventSubscriptionFilter narrows a list of event subscriptions. Empty fields do not.
type EventSubscriptionFilter struct {
	SourceID   string
	TargetType string
	TargetID   string
	Limit      int
	Cursor     *domain.PageCursor
}

// ListEventSubscriptions returns the event subscriptions of every source of the project, newest first. A scope
// of one environment has those that start something of its environment or of the whole project.
func (q *Queries) ListEventSubscriptions(ctx context.Context, scope TenantScope, filter EventSubscriptionFilter) ([]domain.EventSubscription, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListEventSubscriptions")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list event subscriptions: %w", err)
	}
	args := sqlArgs{projectID}
	query := `
		SELECT ` + eventSubscriptionColumns + `
		FROM event_subscriptions sub JOIN event_sources src ON src.id = sub.source_id
		WHERE src.project_id = $1 AND ` + liveProject("$1") + subscriptionReach(&args, environmentID)
	if filter.SourceID != "" {
		query += " AND sub.source_id = " + args.add(filter.SourceID)
	}
	if filter.TargetType != "" {
		query += " AND sub.target_type = " + args.add(filter.TargetType)
	}
	if filter.TargetID != "" {
		query += " AND sub.target_id = " + args.add(filter.TargetID)
	}
	query += keysetAfter(&args, filter.Cursor, "sub.created_at", "sub.id", newestFirst)
	query += keysetOrder("sub.created_at", "sub.id", newestFirst) + " LIMIT " + args.add(filter.Limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list event subscriptions: %w", err)
	}
	subs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.EventSubscription, error) {
		var sub domain.EventSubscription
		err := scanEventSubscription(row, &sub)
		return sub, err
	})
	if err != nil {
		return nil, fmt.Errorf("list event subscriptions: %w", err)
	}
	return subs, nil
}

// newSubscriptionTarget is the row of the target that an update names with $3 and $4, selecting its environment.
const newSubscriptionTarget = `
	SELECT environment_id FROM jobs WHERE $3 = 'job' AND id = $4 AND project_id = $1
	UNION ALL
	SELECT environment_id FROM pipelines WHERE $3 = 'pipeline' AND id = $4 AND project_id = $1
	UNION ALL
	SELECT environment_id FROM workflows WHERE $3 = 'workflow' AND id = $4 AND project_id = $1`

// UpdateEventSubscription writes the target, the filter and the enabled flag of a subscription, and returns it
// as it is then. The source and the creator stay. A new target must be in the scope, or the call is
// ErrEventSubscriptionTarget, and a second subscription of the source for it is ErrEventSubscriptionDuplicate.
// The caller checks first that it may start the target, and that a subscription of the whole project is its to
// change.
func (q *Queries) UpdateEventSubscription(ctx context.Context, scope TenantScope, sub *domain.EventSubscription) (*domain.EventSubscription, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateEventSubscription")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("update event subscription: %w", err)
	}
	args := sqlArgs{projectID, sub.ID, sub.TargetType, sub.TargetID, nilIfEmptyString(string(sub.FilterExpr)), sub.Enabled}
	newInReach := ""
	if environmentID != "" {
		newInReach = " WHERE t.environment_id IS NULL OR t.environment_id = " + args.add(environmentID)
	}
	// A subscription whose target is gone can still be turned off, so only a new target is looked up.
	tag, err := q.db.Exec(ctx, `
		UPDATE event_subscriptions sub SET target_type = $3, target_id = $4::uuid, filter_expr = $5::jsonb, enabled = $6
		FROM event_sources src
		WHERE sub.id = $2 AND src.id = sub.source_id AND src.project_id = $1 AND `+liveProject("$1")+
		subscriptionReach(&args, environmentID)+`
		  AND ((sub.target_type, sub.target_id) = ($3, $4::uuid) OR EXISTS (SELECT 1 FROM (`+newSubscriptionTarget+`) t`+newInReach+`))`, args...)
	switch {
	case violatesUnique(err, "event_subscriptions_source_id_target_type_target_id_key"):
		return nil, refusedAs(ErrEventSubscriptionDuplicate, err)
	case err != nil:
		return nil, fmt.Errorf("update event subscription: %w", err)
	}
	updated, err := q.GetEventSubscription(ctx, scope, sub.ID)
	if err != nil {
		return nil, fmt.Errorf("update event subscription: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrEventSubscriptionTarget
	}
	return updated, nil
}
