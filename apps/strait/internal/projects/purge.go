package projects

import (
	"context"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// purgeBatchRows bounds what one purge transaction deletes.
const purgeBatchRows = 1000

// PurgeStore is what Purger needs from the database.
type PurgeStore interface {
	ListPurgeableProjects(ctx context.Context, system store.SystemScope, deletedBefore time.Time) ([]string, error)
	PurgeProjectBatch(ctx context.Context, scope store.ProjectScope, deletedBefore time.Time, limit int) (store.PurgeBatch, error)
	ListPurgedRecordChains(ctx context.Context, system store.SystemScope) ([]string, error)
	PurgeRecordBatch(ctx context.Context, scope store.ProjectScope, limit int) (store.PurgeBatch, error)
}

var _ PurgeStore = (*store.Queries)(nil)

// Purger removes deleted projects once they can no longer be revived, which is
// domain.ProjectReviveWindow after the delete. A project's Record goes after the
// rest, unless a legal hold keeps it.
type Purger struct {
	store PurgeStore
}

// NewPurger returns a Purger over s.
func NewPurger(s PurgeStore) Purger {
	return Purger{store: s}
}

// Due returns the projects to purge at now, the longest deleted first.
func (p Purger) Due(ctx context.Context, now time.Time) ([]string, error) {
	ids, err := p.store.ListPurgeableProjects(ctx, store.NewSystemScope("project_purge"), now.Add(-domain.ProjectReviveWindow))
	if err != nil {
		return nil, fmt.Errorf("projects due for purge: %w", err)
	}
	return ids, nil
}

// PurgeBatch deletes part of a due project in one transaction. done reports that
// nothing is left, or that the project is not due.
func (p Purger) PurgeBatch(ctx context.Context, projectID string, now time.Time) (deleted int64, done bool, err error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return 0, false, fmt.Errorf("purge project: %w", err)
	}
	batch, err := p.store.PurgeProjectBatch(ctx, scope, now.Add(-domain.ProjectReviveWindow), purgeBatchRows)
	if err != nil {
		return 0, false, fmt.Errorf("purge project %s: %w", projectID, err)
	}
	return batch.Deleted, batch.Done, nil
}

// DueRecords returns the purged projects whose Record can be removed.
func (p Purger) DueRecords(ctx context.Context) ([]string, error) {
	ids, err := p.store.ListPurgedRecordChains(ctx, store.NewSystemScope("project_purge"))
	if err != nil {
		return nil, fmt.Errorf("records due for purge: %w", err)
	}
	return ids, nil
}

// PurgeRecordBatch deletes part of a purged project's Record in one transaction.
// done reports that nothing is left.
func (p Purger) PurgeRecordBatch(ctx context.Context, projectID string) (deleted int64, done bool, err error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return 0, false, fmt.Errorf("purge record: %w", err)
	}
	batch, err := p.store.PurgeRecordBatch(ctx, scope, purgeBatchRows)
	if err != nil {
		return 0, false, fmt.Errorf("purge record of project %s: %w", projectID, err)
	}
	return batch.Deleted, batch.Done, nil
}
