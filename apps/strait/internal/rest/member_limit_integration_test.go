//go:build integration

package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
)

// TestIntegration_MemberLimit_SerializesAssignments runs member assignments the
// way the API does: each request holds its own transaction, which the limit
// check and the insert share.
func TestIntegration_MemberLimit_SerializesAssignments(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	limits, err := usage.ParseLimits(`{"default":{"members":3}}`)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: db.Pool, Limits: limits})
	require.NoError(t, err)

	q := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config:        &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:         q,
		Queue:         newTriggerLimitPgQueQueue(t, db),
		ResourceLimit: svc,
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err = db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "member limit project")
	require.NoError(t, err)
	require.NoError(t, q.SeedProjectSystemRoles(ctx, projectID))
	roles, err := q.ListProjectRolesScoped(ctx, testutil.AccessProjectScope(projectID), 10, nil)
	require.NoError(t, err)
	require.NotEmpty(t, roles)
	roleID := roles[0].ID

	assign := func(userID string) error {
		tx, beginErr := db.Pool.Begin(ctx)
		if beginErr != nil {
			return beginErr
		}
		reqCtx := store.ContextWithTx(ctx, tx)
		m := &domain.ProjectMemberRole{ProjectID: projectID, UserID: userID, RoleID: roleID}
		if assignErr := srv.assignMemberRoleWithLimit(reqCtx, m); assignErr != nil {
			_ = tx.Rollback(ctx)
			return assignErr
		}
		return tx.Commit(ctx)
	}
	countMembers := func() int64 {
		n, countErr := usage.CountResource(ctx, db.Pool, projectID, usage.LimitMembers)
		require.NoError(t, countErr)
		return n
	}

	t.Run("PROJ-042 one under the limit is allowed", func(t *testing.T) {
		require.NoError(t, assign("user-a"))
		require.NoError(t, assign("user-b"))
		assert.EqualValues(t, 2, countMembers())
	})

	t.Run("PROJ-042 two assignments at limit minus one: exactly one succeeds", func(t *testing.T) {
		wg := tasks.New(t)
		var ok, refused atomic.Int64
		for i := range 6 {
			wg.Go(func() {
				assignErr := assign(fmt.Sprintf("racer-%d", i))
				var statusErr huma.StatusError
				switch {
				case assignErr == nil:
					ok.Add(1)
				case errors.As(assignErr, &statusErr) && statusErr.GetStatus() == http.StatusTooManyRequests:
					refused.Add(1)
				default:
					assert.NoError(t, assignErr)
				}
			})
		}
		wg.Wait()

		assert.EqualValues(t, 1, ok.Load())
		assert.EqualValues(t, 5, refused.Load())
		assert.EqualValues(t, 3, countMembers(), "the count never passes the limit")
	})

	t.Run("PROJ-042 at the limit a new member is refused and an existing member can be reassigned", func(t *testing.T) {
		err := assign("one-too-many")
		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		assert.Equal(t, http.StatusTooManyRequests, statusErr.GetStatus())
		assert.EqualValues(t, 3, countMembers())

		require.NoError(t, assign("user-a"), "user-a already holds a slot")
		assert.EqualValues(t, 3, countMembers())
	})
}
