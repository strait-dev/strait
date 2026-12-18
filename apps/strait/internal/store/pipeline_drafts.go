package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// GetPipelineDraft returns the draft of a pipeline of the project, or ErrPipelineDraftNotFound.
func (q *Queries) GetPipelineDraft(ctx context.Context, scope ProjectScope, pipelineID string) (*domain.PipelineDraft, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineDraft")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline draft: %w", err)
	}
	draft := domain.PipelineDraft{PipelineID: pipelineID}
	err = q.db.QueryRow(ctx, `
		SELECT draft_definition, draft_base_version, COALESCE(draft_updated_by, ''), draft_updated_at
		FROM pipelines
		WHERE id = $1 AND project_id = $2 AND draft_definition IS NOT NULL AND `+liveProject("$2"),
		pipelineID, projectID,
	).Scan(&draft.Definition, &draft.BaseVersion, &draft.UpdatedBy, &draft.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPipelineDraftNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get pipeline draft: %w", err)
	}
	return &draft, nil
}

// SavePipelineDraft replaces the draft of a pipeline. A draft without a base version keeps the one the
// saved draft has, and starts from the current version when there is none. The database fills in the rest.
func (q *Queries) SavePipelineDraft(ctx context.Context, scope ProjectScope, draft *domain.PipelineDraft) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SavePipelineDraft")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("save pipeline draft: %w", err)
	}
	err = q.db.QueryRow(ctx, `
		UPDATE pipelines
		SET draft_definition = $3::jsonb,
		    draft_base_version = COALESCE(NULLIF($4, 0), draft_base_version, version),
		    draft_updated_by = $5,
		    draft_updated_at = clock_timestamp()
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2")+`
		RETURNING draft_definition, draft_base_version, draft_updated_at`,
		draft.PipelineID, projectID, draft.Definition, draft.BaseVersion, dbscan.NilIfEmptyString(draft.UpdatedBy),
	).Scan(&draft.Definition, &draft.BaseVersion, &draft.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrPipelineNotFound
	}
	if err != nil {
		return fmt.Errorf("save pipeline draft: %w", err)
	}
	return nil
}

const clearPipelineDraft = `
	UPDATE pipelines
	SET draft_definition = NULL, draft_base_version = NULL, draft_updated_by = NULL, draft_updated_at = NULL
	WHERE id = $1 AND draft_definition IS NOT NULL`

// DeletePipelineDraft discards the draft of a pipeline of the project.
func (q *Queries) DeletePipelineDraft(ctx context.Context, scope ProjectScope, pipelineID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeletePipelineDraft")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete pipeline draft: %w", err)
	}
	tag, err := q.db.Exec(ctx, clearPipelineDraft+` AND project_id = $2 AND `+liveProject("$2"), pipelineID, projectID)
	if err != nil {
		return fmt.Errorf("delete pipeline draft: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrPipelineDraftNotFound
	}
	return nil
}

// PublishPipelineDraft writes w and steps, which the caller made from draft, as the next version and
// removes the draft, in one transaction. It writes nothing when the draft is not the one the caller read,
// or when its base is no longer the current version, so of two publishes at once one wins. Nil steps keep
// those of the current version.
func (q *Queries) PublishPipelineDraft(ctx context.Context, draft *domain.PipelineDraft, w *domain.Pipeline, steps []domain.PipelineStep) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PublishPipelineDraft")
	defer span.End()

	q = q.forRecord(ctx, w.ProjectID)
	err := q.withTxInheritKeys(ctx, func(tx *Queries) error {
		if err := tx.shareProjectConfig(ctx, w.ProjectID); err != nil {
			return err
		}
		// The graph lock comes before the row, as it does in every edit.
		if err := tx.lockPipelineGraphFor(ctx, w.ProjectID, steps); err != nil {
			return err
		}
		var found, same, current bool
		err := tx.db.QueryRow(ctx, `
			SELECT draft_definition IS NOT NULL,
			       COALESCE(draft_updated_at = $3 AND draft_definition = $4::jsonb, false),
			       COALESCE(draft_base_version = version, false)
			FROM pipelines WHERE id = $1 AND project_id = $2 FOR UPDATE`,
			w.ID, w.ProjectID, draft.UpdatedAt, draft.Definition).Scan(&found, &same, &current)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ErrPipelineNotFound
		case err != nil:
			return fmt.Errorf("lock: %w", err)
		case !found:
			return ErrPipelineDraftNotFound
		case !same:
			return ErrPipelineDraftChanged
		case !current:
			return ErrPipelineDraftStale
		}
		if err := tx.publishPipeline(ctx, w, steps); err != nil {
			return err
		}
		if _, err := tx.db.Exec(ctx, clearPipelineDraft, w.ID); err != nil {
			return fmt.Errorf("clear: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("publish pipeline draft: %w", err)
	}
	return nil
}
