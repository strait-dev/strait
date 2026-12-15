//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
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

func TestGetWorkflowRunsByIDsBatch(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	ownerProjectID := owner.ProjectID()
	otherProjectID := other.ProjectID()
	ownerWorkflow := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &ownerProjectID})
	otherWorkflow := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &otherProjectID})
	ownerRun := testutil.MustCreateWorkflowRun(t, ctx, q, ownerWorkflow.ID, &testutil.WorkflowRunOpts{ProjectID: &ownerProjectID})
	otherRun := testutil.MustCreateWorkflowRun(t, ctx, q, otherWorkflow.ID, &testutil.WorkflowRunOpts{ProjectID: &otherProjectID})

	t.Run("DB-001 unscoped batch read matches single reads and drops unknown ids", func(t *testing.T) {
		runs, err := q.GetWorkflowRunsByIDs(ctx, []string{ownerRun.ID, otherRun.ID, ownerRun.ID, "", newID()})
		require.NoError(t, err)
		require.Len(t, runs, 2)
		for _, run := range []*domain.WorkflowRun{ownerRun, otherRun} {
			want, err := q.GetWorkflowRun(ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, want, runs[run.ID])
		}
		empty, err := q.GetWorkflowRunsByIDs(ctx, nil)
		require.NoError(t, err)
		assert.Empty(t, empty)
	})

	t.Run("DB-002 scoped batch read returns only the project's runs and matches single reads", func(t *testing.T) {
		runs, err := q.GetWorkflowRunsByIDsScoped(ctx, owner, []string{ownerRun.ID, otherRun.ID, ownerRun.ID, newID()})
		require.NoError(t, err)
		require.Len(t, runs, 1)
		want, err := q.GetWorkflowRunScoped(ctx, owner, ownerRun.ID)
		require.NoError(t, err)
		assert.Equal(t, want, runs[ownerRun.ID])

		empty, err := q.GetWorkflowRunsByIDsScoped(ctx, owner, nil)
		require.NoError(t, err)
		assert.Empty(t, empty)

		_, err = q.GetWorkflowRunsByIDsScoped(ctx, store.ProjectScope{}, []string{ownerRun.ID})
		assert.ErrorIs(t, err, store.ErrMissingScope)
	})
}
