package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// ErrRowChanged means the row was changed after the caller read the copy it writes back, so the write
// was refused instead of undoing that change. The caller takes LockForEdit and applies its edit again
// (specs/row-edit).
var ErrRowChanged = errors.New("the row was changed after it was read")

// EditedRow is a kind of row whose edit reads it, changes the copy and writes every setting back.
type EditedRow string

const (
	EditedJob                 EditedRow = "job"
	EditedPipeline            EditedRow = "pipeline"
	EditedEnvironment         EditedRow = "environment"
	EditedJobGroup            EditedRow = "job group"
	EditedNotificationChannel EditedRow = "notification channel"
)

// lockRowForEdit is the statement that locks each kind of row.
var lockRowForEdit = map[EditedRow]string{
	EditedJob:                 `SELECT TRUE FROM jobs WHERE id = $1 AND project_id = $2 FOR UPDATE`,
	EditedPipeline:            `SELECT TRUE FROM pipelines WHERE id = $1 AND project_id = $2 FOR UPDATE`,
	EditedEnvironment:         `SELECT TRUE FROM environments WHERE id = $1 AND project_id = $2 FOR NO KEY UPDATE`,
	EditedJobGroup:            `SELECT TRUE FROM job_groups WHERE id = $1 AND project_id = $2 FOR NO KEY UPDATE`,
	EditedNotificationChannel: `SELECT TRUE FROM notification_channels WHERE id = $1 AND project_id = $2 FOR NO KEY UPDATE`,
}

// LockForEdit locks one row of the project until the transaction ends, so what the caller reads next is
// what it writes over. An edit of a pipeline or an environment may take a lock of the whole project, always
// before the row, so that lock is taken first here as well, and the shared lock of the project's configuration
// before both (specs/bundle-apply). A row that is not there locks nothing.
func (q *Queries) LockForEdit(ctx context.Context, scope ProjectScope, row EditedRow, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockForEdit")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock %s for edit: %w", row, err)
	}
	query, ok := lockRowForEdit[row]
	if !ok {
		return fmt.Errorf("lock for edit: unknown row %q", row)
	}
	// An edit of a channel shares nothing with the apply of a bundle, which holds none.
	if row != EditedNotificationChannel {
		err = q.shareProjectConfig(ctx, projectID)
	}
	if err == nil && row == EditedPipeline {
		err = q.lockPipelineGraph(ctx, projectID)
	}
	if err == nil && row == EditedEnvironment {
		err = q.lockEnvironmentTree(ctx, projectID)
	}
	if err != nil {
		return fmt.Errorf("lock %s for edit: %w", row, err)
	}
	var locked bool
	if err := q.db.QueryRow(ctx, query, id, projectID).Scan(&locked); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("lock %s for edit: %w", row, err)
	}
	return nil
}
