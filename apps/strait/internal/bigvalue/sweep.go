package bigvalue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/leonardomso/tick"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/store"
)

const (
	// MaxSweepBatch is the most values one batch deletes.
	MaxSweepBatch = 1000

	// deleteLease is how long the values a batch has claimed are left alone. A
	// batch that died, or an object that could not be deleted, is tried again
	// after it.
	deleteLease = 10 * time.Minute
	// deleteTimeout bounds one delete in object storage.
	deleteTimeout = 10 * time.Second
	// deletesAtOnce is how many objects one batch deletes side by side.
	deletesAtOnce = 8
)

var errSweepBatch = fmt.Errorf("big value batch must be between 1 and %d", MaxSweepBatch)

// SweepResult counts what one batch did. Claimed equal to the limit means there
// may be more. Claimed minus Deleted is left for a later batch.
type SweepResult struct {
	Claimed int
	Deleted int
}

// Release marks every value of the runs as no longer referred to. Call it in the
// transaction that deletes the runs, so a value never outlives its run unseen and
// never goes while its run still refers to it. Sweep deletes the objects after
// the commit.
//
// An upload that is still in flight is left to the grace period: its object may
// arrive after a delete.
func (v *Values) Release(ctx context.Context, tx store.DBTX, projectID string, runIDs ...string) (int64, error) {
	if !isCanonicalUUID(projectID) {
		return 0, ErrInvalidOwner
	}
	for _, id := range runIDs {
		if !isCanonicalUUID(id) {
			return 0, ErrInvalidOwner
		}
	}
	if len(runIDs) == 0 {
		return 0, nil
	}
	tag, err := tx.Exec(ctx, `
		WITH locked AS (
			SELECT id FROM big_values
			WHERE project_id = $1 AND run_id = ANY($2::uuid[]) AND state IN ('stored', 'used')
			ORDER BY id
			FOR UPDATE
		)
		UPDATE big_values v SET state = 'deleting', sweep_after = now()
		FROM locked WHERE v.project_id = $1 AND v.id = locked.id`, projectID, runIDs)
	if err != nil {
		return 0, fmt.Errorf("release big values: %w", err)
	}
	return tag.RowsAffected(), nil
}

// ReleaseProject marks up to limit values of a project that is being purged. The
// purge repeats it until it returns 0, in the same place as it deletes the runs.
// The rows stay until Sweep has deleted their objects, also after the project's
// own row is gone.
func (v *Values) ReleaseProject(ctx context.Context, tx store.DBTX, projectID string, limit int) (int64, error) {
	if !isCanonicalUUID(projectID) {
		return 0, ErrInvalidOwner
	}
	if limit < 1 || limit > MaxSweepBatch {
		return 0, errSweepBatch
	}
	tag, err := tx.Exec(ctx, `
		WITH locked AS (
			SELECT id FROM big_values
			WHERE id = ANY(ARRAY(
				SELECT id FROM big_values
				WHERE project_id = $1 AND state IN ('stored', 'used')
				LIMIT $2
			)) AND project_id = $1 AND state IN ('stored', 'used')
			ORDER BY id
			FOR UPDATE
		)
		UPDATE big_values v SET state = 'deleting', sweep_after = now()
		FROM locked WHERE v.project_id = $1 AND v.id = locked.id`, projectID, limit)
	if err != nil {
		return 0, fmt.Errorf("release big values of project: %w", err)
	}
	return tag.RowsAffected(), nil
}

// DeleteRun releases the values of one run and deletes them now, in batches. Use
// it when nothing refers to them any more and no transaction deletes the run.
// After an error, Sweep does the rest.
func (v *Values) DeleteRun(ctx context.Context, owner Owner) (int, error) {
	if err := owner.check(); err != nil {
		return 0, err
	}
	if v.objects == nil {
		return 0, store.ErrBlobStoreNotConfigured
	}
	ctx = store.ProjectScopedContext(ctx, owner.ProjectID)
	if _, err := v.Release(ctx, v.db, owner.ProjectID, owner.RunID); err != nil {
		return 0, err
	}
	deleted := 0
	for {
		claimed, err := v.claim(ctx, `
			SELECT d.id FROM big_values d
			WHERE d.project_id = $3 AND d.run_id = $4 AND d.state = 'deleting' AND d.sweep_after <= now()
			LIMIT $1`, MaxSweepBatch, owner.ProjectID, owner.RunID)
		if err != nil {
			return deleted, err
		}
		n, err := v.remove(ctx, claimed)
		deleted += n
		if err != nil || len(claimed) < MaxSweepBatch {
			return deleted, err
		}
	}
}

// Sweep deletes one batch of at most limit values that nothing refers to: the
// values of deleted runs, and uploads that no reference used within the grace
// period. It never takes a value in use, and several sweeps may run at once. It
// spans projects, so it needs the platform scope of a background pool.
//
// One object that cannot be deleted does not stop the others. It is in the
// error, and a later batch tries it again.
func (v *Values) Sweep(ctx context.Context, limit int) (SweepResult, error) {
	if limit < 1 || limit > MaxSweepBatch {
		return SweepResult{}, errSweepBatch
	}
	if v.objects == nil {
		return SweepResult{}, store.ErrBlobStoreNotConfigured
	}
	ctx, span := otel.Tracer("strait").Start(store.PlatformContext(ctx, store.PlatformScheduler), "bigvalue.Sweep")
	defer span.End()

	claimed, err := v.claim(ctx, `
		SELECT d.id FROM big_values d
		WHERE d.sweep_after <= now()
		ORDER BY d.sweep_after
		LIMIT $1`, limit)
	if err != nil {
		span.RecordError(err)
		return SweepResult{}, err
	}
	deleted, err := v.remove(ctx, claimed)
	if err != nil {
		span.RecordError(err)
	}
	span.SetAttributes(attribute.Int("values.claimed", len(claimed)), attribute.Int("values.deleted", deleted))
	return SweepResult{Claimed: len(claimed), Deleted: deleted}, err
}

// claimedValue is a value in state deleting under the lease of this batch.
type claimedValue struct {
	projectID string
	id        string
}

// claim moves the values that due selects to state deleting, in one committed
// statement, before any object is touched. due reads without a lock, so the
// locking read checks sweep_after again on the row it has locked: a value that a
// transaction took into use meanwhile has none and is left out. Locks are taken
// in id order, as Use takes them. $1 is the limit and $2 the lease; due's own
// arguments follow.
func (v *Values) claim(ctx context.Context, due string, limit int, args ...any) ([]claimedValue, error) {
	rows, err := v.db.Query(ctx, `
		WITH locked AS (
			SELECT id FROM big_values
			WHERE id = ANY(ARRAY(`+due+`)) AND sweep_after <= now()
			ORDER BY id
			FOR UPDATE
		)
		UPDATE big_values v
		SET state = 'deleting', sweep_after = now() + $2::bigint * interval '1 microsecond'
		FROM locked WHERE v.id = locked.id
		RETURNING v.project_id::text, v.id::text`,
		append([]any{limit, deleteLease.Microseconds()}, args...)...)
	if err != nil {
		return nil, fmt.Errorf("claim big values: %w", err)
	}
	defer rows.Close()
	var claimed []claimedValue
	for rows.Next() {
		var value claimedValue
		if err := rows.Scan(&value.projectID, &value.id); err != nil {
			return nil, fmt.Errorf("scan claimed big value: %w", err)
		}
		claimed = append(claimed, value)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim big values: %w", err)
	}
	return claimed, nil
}

// remove deletes the objects and then the rows of those that are gone, so a
// crash in between leaves a row that says what is still to do.
func (v *Values) remove(ctx context.Context, claimed []claimedValue) (int, error) {
	if len(claimed) == 0 {
		return 0, nil
	}
	results, err := tick.MapAll(ctx, deletesAtOnce, "bigvalue-delete", claimed,
		func(ctx context.Context, value claimedValue) (struct{}, error) {
			ctx, cancel := context.WithTimeout(ctx, deleteTimeout)
			defer cancel()
			if err := v.objects.Delete(ctx, objectKey(value.projectID, value.id)); err != nil {
				return struct{}{}, fmt.Errorf("delete big value %s: %w", value.id, err)
			}
			return struct{}{}, nil
		})
	gone := make([]claimedValue, 0, len(claimed))
	for i, result := range results {
		if result.Err == nil {
			gone = append(gone, claimed[i])
		}
	}
	deleted, forgetErr := v.forget(ctx, gone)
	return deleted, errors.Join(err, forgetErr)
}

// forget deletes the rows of values whose objects are gone. State deleting is
// final, so it needs no check against a new use.
func (v *Values) forget(ctx context.Context, gone []claimedValue) (int, error) {
	if len(gone) == 0 {
		return 0, nil
	}
	projects, ids := make([]string, len(gone)), make([]string, len(gone))
	for i, value := range gone {
		projects[i], ids[i] = value.projectID, value.id
	}
	tag, err := v.db.Exec(ctx, `
		WITH locked AS (
			SELECT v.id FROM big_values v
			JOIN unnest($1::uuid[], $2::uuid[]) AS g(project_id, id) ON v.project_id = g.project_id AND v.id = g.id
			WHERE v.state = 'deleting'
			ORDER BY v.id
			FOR UPDATE OF v
		)
		DELETE FROM big_values v USING locked WHERE v.id = locked.id`, projects, ids)
	if err != nil {
		return 0, fmt.Errorf("forget big values: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
