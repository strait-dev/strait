package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// PipelineLoopError is a definition whose sub-pipelines lead back to the pipeline itself.
type PipelineLoopError struct {
	// Via is the sub-pipeline of the definition that leads back.
	Via string
	// Slug is the slug of that pipeline.
	Slug string
}

func (e *PipelineLoopError) Error() string {
	return fmt.Sprintf("the pipeline would start itself again through the sub-pipeline %q (%s)", e.Slug, e.Via)
}

// CheckPipelineLoop returns a PipelineLoopError when a pipeline with the given steps would start itself
// again. It holds nothing: the write of a version checks again under a lock.
func (q *Queries) CheckPipelineLoop(ctx context.Context, scope ProjectScope, pipelineID string, steps []domain.PipelineStep) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CheckPipelineLoop")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return fmt.Errorf("check pipeline loop: %w", err)
	}
	return q.checkPipelineLoop(ctx, projectID, pipelineID, subPipelinesOf(steps))
}

func subPipelinesOf(steps []domain.PipelineStep) []string {
	return lo.Uniq(lo.FilterMap(steps, func(step domain.PipelineStep, _ int) (string, bool) {
		return step.SubPipelineID, step.SubPipelineID != ""
	}))
}

// lockPipelineGraphFor makes the edits that add an edge between pipelines of the project take turns, until
// the transaction ends. Each then sees the edges of the one before it, so two of them cannot close a loop
// together. An edit without a sub-pipeline adds no edge and does not wait.
func (q *Queries) lockPipelineGraphFor(ctx context.Context, projectID string, steps []domain.PipelineStep) error {
	if len(subPipelinesOf(steps)) == 0 {
		return nil
	}
	return q.lockPipelineGraph(ctx, projectID)
}

func (q *Queries) lockPipelineGraph(ctx context.Context, projectID string) error {
	if _, err := q.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('pipeline-graph:' || $1::text, 0))`, projectID); err != nil {
		return fmt.Errorf("lock pipeline graph: %w", err)
	}
	return nil
}

// checkPipelineLoop walks from subs through every version a new run can start with: the current one, and
// those a canary still routes to.
func (q *Queries) checkPipelineLoop(ctx context.Context, projectID, pipelineID string, subs []string) error {
	if len(subs) == 0 {
		return nil
	}
	var loop PipelineLoopError
	err := q.db.QueryRow(ctx, `
		WITH RECURSIVE reach(via, id) AS (
			SELECT sub, sub FROM unnest($2::uuid[]) sub
			UNION
			SELECT r.via, (s.step ->> 'sub_pipeline_id')::uuid
			FROM reach r
			JOIN pipelines w ON w.id = r.id AND w.project_id = $3
			JOIN pipeline_versions v ON v.pipeline_id = w.id AND (v.version = w.version OR EXISTS (
				SELECT 1 FROM canary_deployments c
				WHERE c.pipeline_id = w.id AND v.version IN (c.source_version, c.target_version)
				  AND (c.status = 'active' OR (c.status = 'rolled_back' AND c.target_version = w.version))))
			CROSS JOIN LATERAL jsonb_array_elements(v.definition -> 'steps') s(step)
			WHERE r.id <> $1 AND s.step ->> 'sub_pipeline_id' IS NOT NULL
		)
		SELECT r.via::text, COALESCE((SELECT w.slug FROM pipelines w WHERE w.id = r.via), '')
		FROM reach r WHERE r.id = $1
		ORDER BY r.via LIMIT 1`,
		pipelineID, subs, projectID).Scan(&loop.Via, &loop.Slug)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check pipeline loop: %w", err)
	}
	return &loop
}
