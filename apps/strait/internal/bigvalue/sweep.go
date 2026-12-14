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
	// MaxSweepBatch is the most values one batch looks at.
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

// SweepResult counts what one batch did. Due equal to the limit means there may
// be more.
type SweepResult struct {
	// Due is how many values the batch looked at. Those that still have an owner
	// are kept.
	Due int
	// Claimed had no owner. Claimed minus Deleted is left for a later batch.
	Claimed int
	Deleted int
}

// Backlog is what waits for a sweep.
type Backlog struct {
	// Due is how many values a sweep may take now.
	Due int64
	// OldestAge is how long the first of them has been due.
	OldestAge time.Duration
}

// Sweep deletes one batch of at most limit values that nothing refers to: the
// values whose last owner is gone, and uploads that no reference used within the
// grace period. It never takes a value in use, and several sweeps may run at once.
// It spans projects, so it needs the platform scope of a background pool.
//
// One object that cannot be deleted does not stop the others. It is in the
// error, and a later batch tries it again.
func (v *Values) Sweep(ctx context.Context, limit int) (SweepResult, error) {
	if limit < 1 || limit > MaxSweepBatch {
		return SweepResult{}, errSweepBatch
	}
	if !v.Configured() {
		return SweepResult{}, store.ErrBlobStoreNotConfigured
	}
	ctx, span := otel.Tracer("strait").Start(store.PlatformContext(ctx, store.PlatformScheduler), "bigvalue.Sweep")
	defer span.End()

	claimed, due, err := store.ClaimDueBigValues(ctx, v.db, limit, deleteLease)
	if err != nil {
		span.RecordError(err)
		return SweepResult{}, err
	}
	deleted, err := v.remove(ctx, claimed)
	if err != nil {
		span.RecordError(err)
	}
	span.SetAttributes(attribute.Int("values.due", due), attribute.Int("values.claimed", len(claimed)), attribute.Int("values.deleted", deleted))
	return SweepResult{Due: due, Claimed: len(claimed), Deleted: deleted}, err
}

// Backlog reads what waits for a sweep, over all projects.
func (v *Values) Backlog(ctx context.Context) (Backlog, error) {
	var backlog Backlog
	var seconds float64
	err := v.db.QueryRow(store.PlatformContext(ctx, store.PlatformScheduler), `
		SELECT count(*), COALESCE(extract(epoch FROM now() - min(sweep_after)), 0)::float8
		FROM big_values WHERE sweep_after <= now()`).Scan(&backlog.Due, &seconds)
	if err != nil {
		return Backlog{}, fmt.Errorf("read big value backlog: %w", err)
	}
	backlog.OldestAge = time.Duration(seconds * float64(time.Second))
	return backlog, nil
}

// remove deletes the objects and then the rows of those that are gone, so a
// crash in between leaves a row that says what is still to do.
func (v *Values) remove(ctx context.Context, claimed []store.ClaimedBigValue) (int, error) {
	if len(claimed) == 0 {
		return 0, nil
	}
	results, err := tick.MapAll(ctx, deletesAtOnce, "bigvalue-delete", claimed,
		func(ctx context.Context, value store.ClaimedBigValue) (struct{}, error) {
			ctx, cancel := context.WithTimeout(ctx, deleteTimeout)
			defer cancel()
			if err := v.objects.Delete(ctx, store.BigValueKey(value.ProjectID, value.ID)); err != nil {
				return struct{}{}, fmt.Errorf("delete big value %s: %w", value.ID, err)
			}
			return struct{}{}, nil
		})
	gone := make([]store.ClaimedBigValue, 0, len(claimed))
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
func (v *Values) forget(ctx context.Context, gone []store.ClaimedBigValue) (int, error) {
	if len(gone) == 0 {
		return 0, nil
	}
	ids := make([]string, len(gone))
	for i, value := range gone {
		ids[i] = value.ID
	}
	tag, err := v.db.Exec(ctx, `
		WITH locked AS (
			SELECT id FROM big_values
			WHERE id = ANY($1::uuid[]) AND state = 'deleting'
			ORDER BY id
			FOR UPDATE
		)
		DELETE FROM big_values v USING locked WHERE v.id = locked.id`, ids)
	if err != nil {
		return 0, fmt.Errorf("forget big values: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
