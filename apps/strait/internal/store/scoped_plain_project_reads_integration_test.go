//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The reads that once took a bare project id hold the project of the caller: another project reads
// none of the rows, a call without a scope is refused, and a soft-deleted project reads none.
func TestScopedEventTriggerReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	projectID := owner.ProjectID()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, Name: "triggers", OrgID: "org-" + newID()}))

	_, run := mustCreateJobRunWithBuildFactory(t, ctx, q, projectID, domain.RunStateWaiting)
	now := time.Now().UTC()
	prefix := "scoped.prefix." + newID() + "."
	mustCreateJobRunEventTrigger(t, ctx, q, projectID, run.ID, domain.EventTriggerStatusWaiting, prefix+"one", now, nil, nil)

	reads := []struct {
		name  string
		count func(scope store.ProjectScope) (int, error)
	}{
		{"ListEventTriggersByProjectScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListEventTriggersByProjectScoped(ctx, scope, "", "", "", 10, nil)
			return len(rows), err
		}},
		{"ListEventTriggersByKeyPrefixScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListEventTriggersByKeyPrefixScoped(ctx, scope, prefix)
			return len(rows), err
		}},
		{"GetEventTriggerStatsScoped", func(scope store.ProjectScope) (int, error) {
			stats, err := q.GetEventTriggerStatsScoped(ctx, scope)
			if err != nil {
				return 0, err
			}
			return stats.TotalCount, nil
		}},
	}
	for _, read := range reads {
		t.Run("DB-004 the owner reads its rows: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Equal(t, 1, n)
		})
		t.Run("DB-004 another project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(other)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.count(store.ProjectScope{})
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}

	_, err := testDB.Pool.Exec(ctx, `UPDATE projects SET deleted_at = now() WHERE id = $1`, projectID)
	require.NoError(t, err)
	for _, read := range reads {
		t.Run("DB-004 a soft-deleted project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
	}
}
