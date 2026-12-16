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
	pipeline := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &projectID})
	pipelineRun := testutil.MustCreatePipelineRun(t, ctx, q, pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &projectID})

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
			name: "pipeline",
			read: func(ctx context.Context, scope store.ProjectScope, id string) (string, error) {
				got, err := q.GetPipelineScoped(ctx, scope, id)
				if err != nil {
					return "", err
				}
				return got.ProjectID, nil
			},
			id:       pipeline.ID,
			notFound: store.ErrPipelineNotFound,
		},
		{
			name: "pipeline run",
			read: func(ctx context.Context, scope store.ProjectScope, id string) (string, error) {
				got, err := q.GetPipelineRunScoped(ctx, scope, id)
				if err != nil {
					return "", err
				}
				return got.ProjectID, nil
			},
			id:       pipelineRun.ID,
			notFound: store.ErrPipelineRunNotFound,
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

func TestPipelineAccessBatchReads(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	ownerProjectID, otherProjectID := owner.ProjectID(), other.ProjectID()
	ownerJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &ownerProjectID})
	otherJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &otherProjectID})
	ownerPipeline := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &ownerProjectID})
	otherPipeline := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &otherProjectID})
	refs := []string{"first", "second"}
	ownerSteps := make([]*domain.PipelineStep, 0, len(refs))
	for _, ref := range refs {
		ownerSteps = append(ownerSteps, testutil.MustCreatePipelineStep(t, ctx, q, ownerPipeline.ID,
			&testutil.PipelineStepOpts{JobID: &ownerJob.ID, StepRef: &ref}))
	}
	otherStepRef := "other"
	otherStep := testutil.MustCreatePipelineStep(t, ctx, q, otherPipeline.ID,
		&testutil.PipelineStepOpts{JobID: &otherJob.ID, StepRef: &otherStepRef})

	canary := &domain.CanaryDeployment{
		PipelineID: ownerPipeline.ID, ProjectID: ownerProjectID,
		SourceVersion: 1, TargetVersion: 2, TrafficPct: 25, Status: "active",
	}
	require.NoError(t, q.CreateCanaryDeployment(ctx, canary))
	otherCanary := &domain.CanaryDeployment{
		PipelineID: otherPipeline.ID, ProjectID: otherProjectID,
		SourceVersion: 1, TargetVersion: 2, TrafficPct: 50, Status: "active",
	}
	require.NoError(t, q.CreateCanaryDeployment(ctx, otherCanary))

	running := domain.WfStatusRunning
	run := testutil.MustCreatePipelineRun(t, ctx, q, ownerPipeline.ID, &testutil.PipelineRunOpts{ProjectID: &ownerProjectID, Status: &running})
	otherRun := testutil.MustCreatePipelineRun(t, ctx, q, otherPipeline.ID, &testutil.PipelineRunOpts{ProjectID: &otherProjectID, Status: &running})
	stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, run.ID, ownerSteps[0].ID,
		&testutil.PipelineStepRunOpts{StepRef: &refs[0]})
	testutil.MustCreatePipelineStepRun(t, ctx, q, otherRun.ID, otherStep.ID,
		&testutil.PipelineStepRunOpts{StepRef: &otherStepRef})

	t.Run("DB-001 pipelines load in one scoped batch and match single reads", func(t *testing.T) {
		got, err := q.GetPipelinesByIDsScoped(ctx, owner, []string{ownerPipeline.ID, otherPipeline.ID, ownerPipeline.ID, "", newID()})
		require.NoError(t, err)
		require.Len(t, got, 1)
		want, err := q.GetPipelineScoped(ctx, owner, ownerPipeline.ID)
		require.NoError(t, err)
		assert.Equal(t, want, got[ownerPipeline.ID])
		empty, err := q.GetPipelinesByIDsScoped(ctx, owner, nil)
		require.NoError(t, err)
		assert.Empty(t, empty)
		_, err = q.GetPipelinesByIDsScoped(ctx, store.ProjectScope{}, []string{ownerPipeline.ID})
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
		got, err := q.ListStepsByPipelineVersionsScoped(ctx, owner, []store.PipelineVersionRef{
			{PipelineID: ownerPipeline.ID, Version: 1},
			{PipelineID: otherPipeline.ID, Version: 1},
			{PipelineID: ownerPipeline.ID, Version: 1},
			{PipelineID: ownerPipeline.ID, Version: 7},
		})
		require.NoError(t, err)
		want, err := q.ListStepsByPipelineVersionScoped(ctx, owner, ownerPipeline.ID, 1)
		require.NoError(t, err)
		key := store.PipelineVersionRef{PipelineID: ownerPipeline.ID, Version: 1}
		require.Len(t, got[key], len(want))
		for i := range want {
			assert.Equal(t, want[i].ID, got[key][i].ID)
		}
		assert.Empty(t, got[store.PipelineVersionRef{PipelineID: otherPipeline.ID, Version: 1}])
		assert.Empty(t, got[store.PipelineVersionRef{PipelineID: ownerPipeline.ID, Version: 7}])
		_ = stepRun
	})

	t.Run("DB-001 latest canaries load in one scoped batch and match single reads", func(t *testing.T) {
		got, err := q.GetLatestPipelineCanariesScoped(ctx, owner, []string{ownerPipeline.ID, otherPipeline.ID, ownerPipeline.ID, ""})
		require.NoError(t, err)
		require.Len(t, got, 1)
		want, err := q.GetLatestPipelineCanary(ctx, owner, ownerPipeline.ID)
		require.NoError(t, err)
		assert.Equal(t, want, got[ownerPipeline.ID])
	})
}

func TestGetPipelineRunsByIDsBatch(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	ownerProjectID := owner.ProjectID()
	otherProjectID := other.ProjectID()
	ownerPipeline := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &ownerProjectID})
	otherPipeline := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &otherProjectID})
	ownerRun := testutil.MustCreatePipelineRun(t, ctx, q, ownerPipeline.ID, &testutil.PipelineRunOpts{ProjectID: &ownerProjectID})
	otherRun := testutil.MustCreatePipelineRun(t, ctx, q, otherPipeline.ID, &testutil.PipelineRunOpts{ProjectID: &otherProjectID})

	t.Run("DB-001 unscoped batch read matches single reads and drops unknown ids", func(t *testing.T) {
		runs, err := q.GetPipelineRunsByIDs(ctx, []string{ownerRun.ID, otherRun.ID, ownerRun.ID, "", newID()})
		require.NoError(t, err)
		require.Len(t, runs, 2)
		for _, run := range []*domain.PipelineRun{ownerRun, otherRun} {
			want, err := q.GetPipelineRun(ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, want, runs[run.ID])
		}
		empty, err := q.GetPipelineRunsByIDs(ctx, nil)
		require.NoError(t, err)
		assert.Empty(t, empty)
	})

	t.Run("DB-002 scoped batch read returns only the project's runs and matches single reads", func(t *testing.T) {
		runs, err := q.GetPipelineRunsByIDsScoped(ctx, owner, []string{ownerRun.ID, otherRun.ID, ownerRun.ID, newID()})
		require.NoError(t, err)
		require.Len(t, runs, 1)
		want, err := q.GetPipelineRunScoped(ctx, owner, ownerRun.ID)
		require.NoError(t, err)
		assert.Equal(t, want, runs[ownerRun.ID])

		empty, err := q.GetPipelineRunsByIDsScoped(ctx, owner, nil)
		require.NoError(t, err)
		assert.Empty(t, empty)

		_, err = q.GetPipelineRunsByIDsScoped(ctx, store.ProjectScope{}, []string{ownerRun.ID})
		assert.ErrorIs(t, err, store.ErrMissingScope)
	})
}
