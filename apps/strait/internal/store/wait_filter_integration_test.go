//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestEventWaitFilterIsStored(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)
	mustClean(t, ctx)
	projectID := testutil.ID("project-wait-filter")
	const filter = `{"eq":[["state","paid"]]}`

	t.Run("TRIG-076 a wait keeps its filter", func(t *testing.T) {
		trigger := &domain.EventTrigger{
			ID: newID(), EventKey: "order:1", ProjectID: projectID, SourceType: domain.EventSourceJobRun,
			Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 60, RequestedAt: time.Now(),
			ExpiresAt: time.Now().Add(time.Minute), FilterExpr: json.RawMessage(filter),
		}
		require.NoError(t, q.CreateEventTrigger(ctx, trigger))

		byKey, err := q.GetEventTriggerByEventKeyForProject(ctx, "order:1", projectID)
		require.NoError(t, err)
		require.NotNil(t, byKey)
		assert.JSONEq(t, filter, string(byKey.FilterExpr))
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)
		byPrefix, err := q.ListEventTriggersByKeyPrefixScoped(ctx, scope, "order:")
		require.NoError(t, err)
		require.Len(t, byPrefix, 1)
		assert.JSONEq(t, filter, string(byPrefix[0].FilterExpr))
	})

	t.Run("TRIG-076 a step keeps its filter in the version a run uses", func(t *testing.T) {
		slug := "wait-filter"
		wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &projectID, Slug: &slug})
		step := testutil.BuildWorkflowStep(wf.ID, nil)
		step.JobID = ""
		step.StepType = domain.WorkflowStepTypeWaitForEvent
		step.EventKey = "order:2"
		step.EventFilterExpr = json.RawMessage(filter)
		require.NoError(t, q.CreateWorkflowStep(ctx, step))
		require.NoError(t, q.CreateWorkflowVersionSnapshot(ctx, wf.ID, wf.Version))

		current, err := q.ListStepsByWorkflow(ctx, wf.ID)
		require.NoError(t, err)
		require.Len(t, current, 1)
		assert.JSONEq(t, filter, string(current[0].EventFilterExpr))
		versioned, err := q.ListStepsByWorkflowVersion(ctx, wf.ID, wf.Version)
		require.NoError(t, err)
		require.Len(t, versioned, 1)
		assert.JSONEq(t, filter, string(versioned[0].EventFilterExpr))
	})
}
