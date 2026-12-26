package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// RunFacts is what a webhook says about a run beside its change. The fields are those of events.RunFacts, which the
// relay reads through events.NewStore.
type RunFacts struct {
	ProjectID string
	Kind      domain.RunKind
	// TargetID is the job, pipeline or workflow the run is of, and VersionID the version it runs, empty for none.
	TargetID  string
	VersionID string
	// ParentRunID is the run that called this one, the pipeline run of its step, or the run whose cleanups it carries
	// out, and empty for a run that no other run started.
	ParentRunID string
}

// SubscriptionFilter narrows the run.* events of a webhook subscription. No Kinds takes every kind.
type SubscriptionFilter struct {
	Kinds        []domain.RunKind
	TopLevelOnly bool
}

// ListRunFacts returns the facts of the runs, of any project. A run that is gone, or an id that is not a uuid, has no
// entry.
func (q *Queries) ListRunFacts(ctx context.Context, system SystemScope, runIDs []string) (map[string]RunFacts, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunFacts")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list run facts: %w", err)
	}
	ids := lo.Filter(runIDs, func(id string, _ int) bool { return isCanonicalUUID(id) })
	if len(ids) == 0 {
		return map[string]RunFacts{}, nil
	}
	// run-kinds: all. It reads the kind of a run of any kind.
	rows, err := q.db.Query(ctx, `
		SELECT r.id::text, r.project_id::text, r.kind, COALESCE(r.definition_id::text, ''),
		       COALESCE(r.version_id::text, r.pipeline_version_id, ''),
		       COALESCE(r.parent_run_id,
		           (SELECT s.pipeline_run_id FROM pipeline_step_runs s WHERE s.id = r.pipeline_step_run_id),
		           (SELECT l.parent_run_id FROM workflow_cleanups l WHERE l.cleanup_run_id = r.id AND r.kind = 'workflow'))::text
		FROM runs r WHERE r.id = ANY($1::uuid[])`, ids)
	if err != nil {
		return nil, fmt.Errorf("list run facts: %w", err)
	}
	facts := make(map[string]RunFacts, len(ids))
	var (
		id     string
		fact   RunFacts
		parent *string
	)
	if _, err := pgx.ForEachRow(rows, []any{&id, &fact.ProjectID, &fact.Kind, &fact.TargetID, &fact.VersionID, &parent}, func() error {
		fact.ParentRunID = lo.FromPtr(parent)
		facts[id] = fact
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list run facts: %w", err)
	}
	return facts, nil
}

// ListSubscriptionFilters returns the filter of each of the webhook subscriptions that has one.
func (q *Queries) ListSubscriptionFilters(ctx context.Context, system SystemScope, subscriptionIDs []string) (map[string]SubscriptionFilter, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListSubscriptionFilters")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list webhook subscription filters: %w", err)
	}
	if len(subscriptionIDs) == 0 {
		return map[string]SubscriptionFilter{}, nil
	}
	rows, err := q.db.Query(ctx, `
		SELECT id::text, kinds, top_level_only FROM webhook_subscriptions
		WHERE id = ANY($1::uuid[]) AND (kinds IS NOT NULL OR top_level_only)`, subscriptionIDs)
	if err != nil {
		return nil, fmt.Errorf("list webhook subscription filters: %w", err)
	}
	filters := map[string]SubscriptionFilter{}
	var (
		id       string
		kinds    []domain.RunKind
		topLevel bool
	)
	if _, err := pgx.ForEachRow(rows, []any{&id, &kinds, &topLevel}, func() error {
		filters[id] = SubscriptionFilter{Kinds: append([]domain.RunKind(nil), kinds...), TopLevelOnly: topLevel}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list webhook subscription filters: %w", err)
	}
	return filters, nil
}
