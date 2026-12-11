//go:build integration

package api

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// An event's run passes the dependency gate. Its key names the event, which no
// upstream run shares, so it pairs with upstream runs by dependency_key alone.
func TestRUNS350_EventRunsAreHeldAndPairedByDependencyKey(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: appRoleScopedPool(t, db),
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-event-gate", Name: "event gate"}))
	upstream := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	downstream := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	require.NoError(t, st.CreateJobDependency(ctx, &domain.JobDependency{
		JobID: downstream.ID, DependsOnJobID: upstream.ID, Condition: "completed",
	}))
	source := &domain.EventSource{ProjectID: projectID, Name: "orders", Enabled: true}
	require.NoError(t, st.CreateEventSource(ctx, source))
	require.NoError(t, st.CreateEventSubscription(ctx, &domain.EventSubscription{
		SourceID: source.ID, TargetType: "job", TargetID: downstream.ID, Enabled: true,
	}))

	dispatch := func(t *testing.T, dedupeKey string) *domain.JobRun {
		t.Helper()
		body, err := eventDispatchRequestTx(t, srv, DispatchEventRequest{
			Source: "orders", ProjectID: projectID, DedupeKey: dedupeKey,
			Payload: []byte(`{"dependency_key":"order-7"}`),
		})
		require.NoError(t, err)
		require.Len(t, body.Results, 1)
		run, err := st.GetRun(ctx, body.Results[0].RunID)
		require.NoError(t, err)
		return run
	}

	held := dispatch(t, "before-upstream")
	assert.Equal(t, domain.RunStateWaiting, held.Status)
	assert.NotNil(t, held.ExpiresAt)
	assert.Equal(t, "order-7", held.Metadata[dependencyKeyMetadata])

	done := testutil.BuildRun(upstream, &testutil.RunOpts{Status: new(domain.RunStateCompleted)})
	done.Metadata = map[string]string{dependencyKeyMetadata: "order-7"}
	require.NoError(t, st.CreateRun(ctx, done))

	satisfied, err := st.AreJobDependenciesSatisfied(ctx, held)
	require.NoError(t, err)
	assert.True(t, satisfied, "the release sweep can queue the held run")
	assert.Equal(t, domain.RunStateQueued, dispatch(t, "after-upstream").Status)
}
