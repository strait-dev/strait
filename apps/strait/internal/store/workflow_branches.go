package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// CountWorkflowBranches returns, for each group of the run, how many of its branches have a row in the journal, without
// the branches named in paths. A group is a branch path up to its label ("pages:0:"), and a path is the group and the
// label. It is the workflows.BranchCounter of a saver.
func (q *Queries) CountWorkflowBranches(ctx context.Context, scope ProjectScope, runID string, groups, paths []string) ([]int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountWorkflowBranches")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("count workflow branches: %w", err)
	}
	if len(groups) == 0 {
		return nil, nil
	}
	// A step deeper inside a branch counts for the branch: its path is cut at the first slash after the group. The
	// journal of the run is read once, however many groups there are.
	rows, err := q.db.Query(ctx, `
		WITH journal AS MATERIALIZED (
			SELECT DISTINCT s.branch FROM workflow_run_steps s WHERE s.run_id = $1::uuid AND s.project_id = $2::uuid AND s.branch <> ''
		)
		SELECT count(DISTINCT p.path)::int
		FROM unnest($3::text[]) WITH ORDINALITY g(prefix, ord)
		LEFT JOIN LATERAL (
			SELECT g.prefix || split_part(substr(j.branch, length(g.prefix) + 1), '/', 1) AS path
			FROM journal j WHERE starts_with(j.branch, g.prefix)
		) p ON p.path <> ALL (COALESCE($4::text[], ARRAY[]::text[]))
		GROUP BY g.ord ORDER BY g.ord`, runID, projectID, groups, paths)
	if err != nil {
		return nil, fmt.Errorf("count workflow branches: %w", err)
	}
	counts, err := pgx.CollectRows(rows, pgx.RowTo[int])
	if err != nil {
		return nil, fmt.Errorf("count workflow branches: %w", err)
	}
	return counts, nil
}
