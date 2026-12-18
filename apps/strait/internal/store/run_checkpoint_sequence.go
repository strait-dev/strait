package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrCheckpointNotFound says that a run of the project has no checkpoint with a sequence number.
var ErrCheckpointNotFound = errors.New("run checkpoint not found")

// GetRunCheckpointBySequence returns the checkpoint a run of the scope's project saved with a
// sequence number.
func (q *Queries) GetRunCheckpointBySequence(ctx context.Context, scope ProjectScope, runID string, sequence int) (*domain.RunCheckpoint, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunCheckpointBySequence")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get run checkpoint: %w", err)
	}
	// run-kinds: job, workflow, agent, external. The caller has read the run it names.
	row := q.db.QueryRow(ctx, `
		SELECT c.id, c.run_id, c.sequence, c.source, c.state, c.created_at
		FROM run_checkpoints c
		WHERE c.run_id = $1 AND c.sequence = $2::bigint
		  AND EXISTS (SELECT 1 FROM runs r WHERE r.id = c.run_id AND r.project_id = $3 AND `+liveProject("$3")+`)`,
		runID, sequence, projectID)
	checkpoint, err := scanRunCheckpoint(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrCheckpointNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get run checkpoint: %w", err)
	}
	return checkpoint, nil
}
