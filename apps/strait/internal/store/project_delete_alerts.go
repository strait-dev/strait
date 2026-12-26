package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The operator hears of a project delete from project_tombstones, which a
// trigger writes and the application role cannot, so a delete made with SQL is
// heard of as one made through the API is. specs/delete-alert models the sweep.

// projectDeleteTimeLayout is the form deleted_at takes in the platform entry,
// with every microsecond digit, so that an entry matches one delete exactly.
const projectDeleteTimeLayout = "2006-01-02T15:04:05.000000Z"

// projectDeleteUnannounced matches a tombstone t with no platform entry. Older
// deletes are left out: the chain they could warn about is erased by then, and
// trimming the platform chain must not announce them again.
const projectDeleteUnannounced = `t.deleted_at > now() - interval '30 days' AND NOT EXISTS (
	SELECT 1 FROM record_entries e
	WHERE e.project_id = '00000000-0000-0000-0000-000000000000'
	  AND e.subject_type = 'project' AND e.subject_id = t.project_id::text AND e.run_id IS NULL
	  AND e.action = 'project.delete_requested'
	  AND e.data->>'deleted_at' = to_char(t.deleted_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'))`

// ListUnannouncedProjectDeletes returns the project deletes the platform chain
// does not name yet, oldest first.
func (q *Queries) ListUnannouncedProjectDeletes(ctx context.Context, system SystemScope, limit int) ([]domain.ProjectDelete, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListUnannouncedProjectDeletes")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list project deletes: %w", err)
	}
	var deletes []domain.ProjectDelete
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		rows, err := tq.db.Query(ctx, `
			SELECT t.project_id::text, COALESCE(o.external_ref, ''), t.deleted_at
			FROM project_tombstones t
			LEFT JOIN projects p ON p.id = t.project_id
			LEFT JOIN organizations o ON o.id = p.org_id
			WHERE `+projectDeleteUnannounced+`
			ORDER BY t.deleted_at, t.project_id
			LIMIT $1`, limit)
		if err != nil {
			return err
		}
		deletes, err = pgx.CollectRows(rows, pgx.RowToStructByPos[domain.ProjectDelete])
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("list project deletes: %w", err)
	}
	return deletes, nil
}

// AnnounceProjectDelete appends project.delete_requested to the platform chain.
// announced is false when another scheduler did it first or the project was
// revived since it was listed.
func (q *Queries) AnnounceProjectDelete(ctx context.Context, system SystemScope, deleted domain.ProjectDelete) (announced bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AnnounceProjectDelete")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return false, fmt.Errorf("announce project delete: %w", err)
	}
	details := map[string]any{
		keyProjectID:  deleted.ProjectID,
		"deleted_at":  deleted.DeletedAt.UTC().Format(projectDeleteTimeLayout),
		"erase_after": deleted.EraseAfter().UTC().Format(time.RFC3339),
	}
	if deleted.OrgID != "" {
		details["org_id"] = deleted.OrgID
	}
	data, err := json.Marshal(details)
	if err != nil {
		return false, fmt.Errorf("announce project delete: %w", err)
	}
	err = q.inEveryProject(ctx, func(ctx context.Context, tx *Queries) error {
		announced = false
		// Held until commit, so a second scheduler looks after this append.
		if _, err := tx.lockRecordHead(ctx, auditProjectKey("")); err != nil {
			return err
		}
		var due bool
		if err := tx.db.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM project_tombstones t
				WHERE t.project_id = $1::uuid AND t.deleted_at = $2 AND `+projectDeleteUnannounced+`)`,
			deleted.ProjectID, deleted.DeletedAt,
		).Scan(&due); err != nil {
			return fmt.Errorf("look for an earlier entry: %w", err)
		}
		if !due {
			return nil
		}
		if err := tx.appendRecordEntries(ctx, []*domain.AuditEvent{{
			ActorID:      auditSystemActor,
			ActorType:    auditSystemActor,
			Action:       domain.AuditActionProjectDeleteRequested,
			ResourceType: "project",
			ResourceID:   deleted.ProjectID,
			Details:      data,
		}}); err != nil {
			return err
		}
		announced = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("announce project delete %s: %w", deleted.ProjectID, err)
	}
	return announced, nil
}
