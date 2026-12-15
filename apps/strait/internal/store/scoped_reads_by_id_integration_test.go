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

func TestWorkflowAccessBatchReads(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	ownerProjectID, otherProjectID := owner.ProjectID(), other.ProjectID()
	ownerJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &ownerProjectID})
	otherJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &otherProjectID})
	ownerWorkflow := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &ownerProjectID})
	otherWorkflow := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &otherProjectID})
	refs := []string{"first", "second"}
	ownerSteps := make([]*domain.WorkflowStep, 0, len(refs))
	for _, ref := range refs {
		ownerSteps = append(ownerSteps, testutil.MustCreateWorkflowStep(t, ctx, q, ownerWorkflow.ID,
			&testutil.WorkflowStepOpts{JobID: &ownerJob.ID, StepRef: &ref}))
	}
	otherStepRef := "other"
	otherStep := testutil.MustCreateWorkflowStep(t, ctx, q, otherWorkflow.ID,
		&testutil.WorkflowStepOpts{JobID: &otherJob.ID, StepRef: &otherStepRef})
	require.NoError(t, q.CreateWorkflowVersionSnapshot(ctx, ownerWorkflow.ID, ownerWorkflow.Version))
	require.NoError(t, q.CreateWorkflowVersionSnapshot(ctx, otherWorkflow.ID, otherWorkflow.Version))

	ownerStepValues := make([]domain.WorkflowStep, 0, len(ownerSteps))
	for _, step := range ownerSteps {
		ownerStepValues = append(ownerStepValues, *step)
	}
	snapshot, err := q.GetOrCreateWorkflowSnapshot(ctx, ownerWorkflow, ownerStepValues)
	require.NoError(t, err)

	canary := &domain.CanaryDeployment{
		WorkflowID: ownerWorkflow.ID, ProjectID: ownerProjectID,
		SourceVersion: 1, TargetVersion: 2, TrafficPct: 25, Status: "active",
	}
	require.NoError(t, q.CreateCanaryDeployment(ctx, canary))
	otherCanary := &domain.CanaryDeployment{
		WorkflowID: otherWorkflow.ID, ProjectID: otherProjectID,
		SourceVersion: 1, TargetVersion: 2, TrafficPct: 50, Status: "active",
	}
	require.NoError(t, q.CreateCanaryDeployment(ctx, otherCanary))

	running := domain.WfStatusRunning
	run := testutil.MustCreateWorkflowRun(t, ctx, q, ownerWorkflow.ID, &testutil.WorkflowRunOpts{ProjectID: &ownerProjectID, Status: &running})
	otherRun := testutil.MustCreateWorkflowRun(t, ctx, q, otherWorkflow.ID, &testutil.WorkflowRunOpts{ProjectID: &otherProjectID, Status: &running})
	stepRun := testutil.MustCreateWorkflowStepRun(t, ctx, q, run.ID, ownerSteps[0].ID,
		&testutil.WorkflowStepRunOpts{StepRef: &refs[0]})
	testutil.MustCreateWorkflowStepRun(t, ctx, q, otherRun.ID, otherStep.ID,
		&testutil.WorkflowStepRunOpts{StepRef: &otherStepRef})

	t.Run("DB-001 workflows load in one scoped batch and match single reads", func(t *testing.T) {
		got, err := q.GetWorkflowsByIDsScoped(ctx, owner, []string{ownerWorkflow.ID, otherWorkflow.ID, ownerWorkflow.ID, "", newID()})
		require.NoError(t, err)
		require.Len(t, got, 1)
		want, err := q.GetWorkflowScoped(ctx, owner, ownerWorkflow.ID)
		require.NoError(t, err)
		assert.Equal(t, want, got[ownerWorkflow.ID])
		empty, err := q.GetWorkflowsByIDsScoped(ctx, owner, nil)
		require.NoError(t, err)
		assert.Empty(t, empty)
		_, err = q.GetWorkflowsByIDsScoped(ctx, store.ProjectScope{}, []string{ownerWorkflow.ID})
		assert.ErrorIs(t, err, store.ErrMissingScope)
	})

	t.Run("DB-001 jobs load in one scoped batch and match single reads", func(t *testing.T) {
		got, err := q.GetJobsByIDsScoped(ctx, owner, []string{ownerJob.ID, otherJob.ID, ownerJob.ID, "", newID()})
		require.NoError(t, err)
		require.Len(t, got, 1)
		want, err := q.GetJobScoped(ctx, owner, ownerJob.ID)
		require.NoError(t, err)
		assert.Equal(t, want, got[ownerJob.ID])
	})

	t.Run("DB-001 version step sets load in one scoped batch and match single reads", func(t *testing.T) {
		got, err := q.ListStepsByWorkflowVersionsScoped(ctx, owner, []store.WorkflowVersionRef{
			{WorkflowID: ownerWorkflow.ID, Version: 1},
			{WorkflowID: otherWorkflow.ID, Version: 1},
			{WorkflowID: ownerWorkflow.ID, Version: 1},
			{WorkflowID: ownerWorkflow.ID, Version: 7},
		})
		require.NoError(t, err)
		want, err := q.ListStepsByWorkflowVersionScoped(ctx, owner, ownerWorkflow.ID, 1)
		require.NoError(t, err)
		require.Len(t, got[store.WorkflowVersionRef{WorkflowID: ownerWorkflow.ID, Version: 1}], len(want))
		for i := range want {
			assert.Equal(t, want[i].ID, got[store.WorkflowVersionRef{WorkflowID: ownerWorkflow.ID, Version: 1}][i].ID)
		}
		assert.Empty(t, got[store.WorkflowVersionRef{WorkflowID: otherWorkflow.ID, Version: 1}])
		assert.Empty(t, got[store.WorkflowVersionRef{WorkflowID: ownerWorkflow.ID, Version: 7}])
	})

	t.Run("DB-001 latest canaries load in one scoped batch and match single reads", func(t *testing.T) {
		got, err := q.GetLatestWorkflowCanariesScoped(ctx, owner, []string{ownerWorkflow.ID, otherWorkflow.ID, ownerWorkflow.ID, ""})
		require.NoError(t, err)
		require.Len(t, got, 1)
		want, err := q.GetLatestWorkflowCanary(ctx, owner, ownerWorkflow.ID)
		require.NoError(t, err)
		assert.Equal(t, want, got[ownerWorkflow.ID])
	})

	t.Run("DB-001 snapshots load in one scoped batch and match single reads", func(t *testing.T) {
		got, err := q.GetWorkflowSnapshotsByIDsScoped(ctx, owner, []string{snapshot.ID, snapshot.ID, "", newID()})
		require.NoError(t, err)
		require.Len(t, got, 1)
		want, err := q.GetWorkflowSnapshotScoped(ctx, owner, snapshot.ID)
		require.NoError(t, err)
		assert.Equal(t, want, got[snapshot.ID])
	})

	t.Run("DB-001 step runs load in one scoped batch and match single reads", func(t *testing.T) {
		got, err := q.ListStepRunsByWorkflowRunsScoped(ctx, owner, []string{run.ID, otherRun.ID, run.ID, "", newID()}, 10000)
		require.NoError(t, err)
		want, err := q.ListStepRunsByWorkflowRunScoped(ctx, owner, run.ID, 10000, nil)
		require.NoError(t, err)
		assert.Equal(t, want, got[run.ID])
		assert.NotEmpty(t, got[run.ID])
		assert.Empty(t, got[otherRun.ID])
		for i := range got[run.ID] {
			assert.Equal(t, stepRun.ID, got[run.ID][i].ID)
		}
	})

	t.Run("DB-001 running counts load in one scoped batch and match single reads", func(t *testing.T) {
		got, err := q.CountRunningWorkflowRunsByIDsScoped(ctx, owner, []string{ownerWorkflow.ID, otherWorkflow.ID, ownerWorkflow.ID, ""})
		require.NoError(t, err)
		want, err := q.CountRunningWorkflowRunsScoped(ctx, owner, ownerWorkflow.ID)
		require.NoError(t, err)
		assert.Equal(t, want, got[ownerWorkflow.ID])
		assert.Zero(t, got[otherWorkflow.ID])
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
