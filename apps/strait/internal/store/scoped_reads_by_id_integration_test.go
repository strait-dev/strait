//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scopedRead is one read by id of a row that owner holds, run under another
// scope.
type scopedRead struct {
	name string
	// read returns the project of the row it found.
	read     func(ctx context.Context, scope store.ProjectScope, id string) (string, error)
	id       string
	notFound error
}

func TestScopedReadsByIDHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	run := mustCreateRun(t, ctx, q, job)
	projectID := owner.ProjectID()
	workflow := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &projectID})
	workflowRun := testutil.MustCreateWorkflowRun(t, ctx, q, workflow.ID, &testutil.WorkflowRunOpts{ProjectID: &projectID})

	subscription := &domain.WebhookSubscription{
		ProjectID: projectID, WebhookURL: "https://example.com/hook", EventTypes: []string{"run.completed"}, Secret: "secret", Active: true,
	}
	require.NoError(t, q.CreateWebhookSubscription(ctx, subscription))

	reads := []scopedRead{
		{
			name: "webhook subscription",
			read: func(ctx context.Context, scope store.ProjectScope, id string) (string, error) {
				got, err := q.GetWebhookSubscriptionScoped(ctx, scope, id)
				if err != nil {
					return "", err
				}
				return got.ProjectID, nil
			},
			id:       subscription.ID,
			notFound: store.ErrWebhookSubscriptionNotFound,
		},
		{
			name: "run",
			read: func(ctx context.Context, scope store.ProjectScope, id string) (string, error) {
				got, err := q.GetRunScoped(ctx, scope, id)
				if err != nil {
					return "", err
				}
				return got.ProjectID, nil
			},
			id:       run.ID,
			notFound: store.ErrRunNotFound,
		},
		{
			name: "job",
			read: func(ctx context.Context, scope store.ProjectScope, id string) (string, error) {
				got, err := q.GetJobScoped(ctx, scope, id)
				if err != nil {
					return "", err
				}
				return got.ProjectID, nil
			},
			id:       job.ID,
			notFound: store.ErrJobNotFound,
		},
		{
			name: "workflow",
			read: func(ctx context.Context, scope store.ProjectScope, id string) (string, error) {
				got, err := q.GetWorkflowScoped(ctx, scope, id)
				if err != nil {
					return "", err
				}
				return got.ProjectID, nil
			},
			id:       workflow.ID,
			notFound: store.ErrWorkflowNotFound,
		},
		{
			name: "workflow run",
			read: func(ctx context.Context, scope store.ProjectScope, id string) (string, error) {
				got, err := q.GetWorkflowRunScoped(ctx, scope, id)
				if err != nil {
					return "", err
				}
				return got.ProjectID, nil
			},
			id:       workflowRun.ID,
			notFound: store.ErrWorkflowRunNotFound,
		},
	}

	for _, read := range reads {
		t.Run("DB-001 the owner reads its row: "+read.name, func(t *testing.T) {
			got, err := read.read(ctx, owner, read.id)
			require.NoError(t, err)
			assert.Equal(t, owner.ProjectID(), got)
		})
		t.Run("DB-002 another project gets the answer of an unknown id: "+read.name, func(t *testing.T) {
			_, foreign := read.read(ctx, other, read.id)
			_, unknown := read.read(ctx, other, newID())
			require.ErrorIs(t, foreign, read.notFound)
			require.ErrorIs(t, unknown, read.notFound)
			assert.Equal(t, unknown.Error(), foreign.Error())
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.read(ctx, store.ProjectScope{}, read.id)
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}

	staging := mustEnvironmentScope(t, ctx, q, owner, "staging")
	production := mustEnvironmentScope(t, ctx, q, owner, "production")
	stagingJob := mustTaggedJob(t, ctx, q, owner.ProjectID(), staging.EnvironmentID())
	stagingRun := mustCreateRun(t, ctx, q, stagingJob)

	t.Run("DB-003 another environment of the project does not read the job or its run", func(t *testing.T) {
		got, err := q.GetJobScoped(ctx, staging, stagingJob.ID)
		require.NoError(t, err)
		assert.Equal(t, staging.EnvironmentID(), got.EnvironmentID)
		gotRun, err := q.GetRunScoped(ctx, staging, stagingRun.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, gotRun.Status)

		_, err = q.GetJobScoped(ctx, production, stagingJob.ID)
		require.ErrorIs(t, err, store.ErrJobNotFound)
		_, err = q.GetRunScoped(ctx, production, stagingRun.ID)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	})
}
