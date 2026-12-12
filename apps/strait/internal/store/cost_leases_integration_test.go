//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestUsageLeasesLeaveWithTheirProject(t *testing.T) {
	t.Run("PROJ-010 deleting a project drops its leases, so no flush writes its usage back", func(t *testing.T) {
		ctx := context.Background()
		st := mustStore(t)
		project := &domain.Project{ID: newID(), OrgID: "org-lease-delete", Name: "Leased"}
		require.NoError(t, st.CreateProject(ctx, project))
		scope := scopedProject(project.ID)
		slice, err := st.GrantUsageLease(ctx, scope, domain.UsageLeaseGrant{
			Meter: domain.UsageMeterRuns, Day: domain.UsageDay(time.Now()), TTL: time.Hour,
		})
		require.NoError(t, err)
		spent, err := st.SpendUsageLease(ctx, scope, slice.LeaseID, 3)
		require.NoError(t, err)
		require.True(t, spent)

		require.NoError(t, st.DeleteProject(ctx, scope))
		_, err = st.FlushUsageLeases(ctx, store.NewSystemScope("usage-leases"), []string{slice.LeaseID}, time.Hour)
		require.NoError(t, err)

		var rows int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM usage_daily WHERE project_id = $1)
				+ (SELECT count(*) FROM usage_leases WHERE project_id = $1)`, project.ID).Scan(&rows))
		assert.Zero(t, rows)
	})
}
