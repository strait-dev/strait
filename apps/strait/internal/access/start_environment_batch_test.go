//nolint:testifylint // batch-check cases compare many per-run outcomes
package access

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type batchReadCounts struct {
	workflows, steps, jobs, canaries int
}

type batchStartTargetFake struct {
	startTargetsFake

	batchErr error
	batch    batchReadCounts
	single   batchReadCounts
}

func (f *batchStartTargetFake) GetJob(ctx context.Context, id string) (*domain.Job, error) {
	f.single.jobs++
	return f.startTargetsFake.GetJob(ctx, id)
}

func (f *batchStartTargetFake) GetPipeline(ctx context.Context, id string) (*domain.Pipeline, error) {
	f.single.workflows++
	return f.startTargetsFake.GetPipeline(ctx, id)
}

func (f *batchStartTargetFake) ListStepsByPipelineVersionScoped(ctx context.Context, scope store.ProjectScope, id string, version int) ([]domain.PipelineStep, error) {
	f.single.steps++
	return f.startTargetsFake.ListStepsByPipelineVersionScoped(ctx, scope, id, version)
}

func (f *batchStartTargetFake) GetLatestPipelineCanary(ctx context.Context, scope store.ProjectScope, id string) (*domain.CanaryDeployment, error) {
	f.single.canaries++
	return f.startTargetsFake.GetLatestPipelineCanary(ctx, scope, id)
}

func (f *batchStartTargetFake) GetPipelinesByIDsScoped(ctx context.Context, _ store.ProjectScope, ids []string) (map[string]*domain.Pipeline, error) {
	f.batch.workflows++
	if f.batchErr != nil {
		return nil, f.batchErr
	}
	out := make(map[string]*domain.Pipeline, len(ids))
	for _, id := range ids {
		wf, err := f.startTargetsFake.GetPipeline(ctx, id)
		if errors.Is(err, store.ErrPipelineNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[id] = wf
	}
	return out, nil
}

func (f *batchStartTargetFake) GetJobsByIDsScoped(ctx context.Context, _ store.ProjectScope, ids []string) (map[string]*domain.Job, error) {
	f.batch.jobs++
	if f.batchErr != nil {
		return nil, f.batchErr
	}
	out := make(map[string]*domain.Job, len(ids))
	for _, id := range ids {
		job, err := f.startTargetsFake.GetJob(ctx, id)
		if errors.Is(err, store.ErrJobNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[id] = job
	}
	return out, nil
}

func (f *batchStartTargetFake) ListStepsByPipelineVersionsScoped(ctx context.Context, scope store.ProjectScope, refs []store.PipelineVersionRef) (map[store.PipelineVersionRef][]domain.PipelineStep, error) {
	f.batch.steps++
	if f.batchErr != nil {
		return nil, f.batchErr
	}
	out := make(map[store.PipelineVersionRef][]domain.PipelineStep, len(refs))
	for _, ref := range refs {
		steps, err := f.startTargetsFake.ListStepsByPipelineVersionScoped(ctx, scope, ref.PipelineID, ref.Version)
		if err != nil {
			return nil, err
		}
		out[ref] = steps
	}
	return out, nil
}

func (f *batchStartTargetFake) GetLatestPipelineCanariesScoped(ctx context.Context, scope store.ProjectScope, workflowIDs []string) (map[string]*domain.CanaryDeployment, error) {
	f.batch.canaries++
	if f.batchErr != nil {
		return nil, f.batchErr
	}
	out := make(map[string]*domain.CanaryDeployment, len(workflowIDs))
	for _, id := range workflowIDs {
		canary, err := f.startTargetsFake.GetLatestPipelineCanary(ctx, scope, id)
		if errors.Is(err, domain.ErrCanaryNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[id] = canary
	}
	return out, nil
}

func batchCheckFixture() *batchStartTargetFake {
	job := func(id string) domain.PipelineStep { return domain.PipelineStep{JobID: id} }
	sub := func(id string) domain.PipelineStep { return domain.PipelineStep{SubPipelineID: id} }
	approval := domain.PipelineStep{StepType: domain.PipelineStepTypeApproval}
	return &batchStartTargetFake{
		jobs: map[string]string{"here": "env-a", "there": "env-b", "nowhere": ""},
		pipelines: map[string]int{
			"local": 1, "mixed": 1, "compensates": 1, "nested": 1, "nests-out": 1,
			"cycle": 1, "no-jobs": 1, "canary": 1, "parent-canary": 1,
			"gone-job": 1, "rolled-back": 2, "edited-since": 3, "recurses": 2,
		},
		steps: map[string]map[int][]domain.PipelineStep{
			"local":         {1: {job("here"), approval}},
			"mixed":         {1: {job("here"), job("there")}},
			"compensates":   {1: {domain.PipelineStep{JobID: "here", CompensationJobID: "there"}}},
			"nested":        {1: {sub("local")}},
			"nests-out":     {1: {job("here"), sub("mixed")}},
			"cycle":         {1: {job("here"), sub("cycle")}},
			"no-jobs":       {1: {approval}},
			"canary":        {1: {job("here")}, 2: {job("there")}},
			"parent-canary": {1: {sub("canary")}},
			"gone-job":      {1: {job("deleted")}},
			"rolled-back":   {1: {job("there")}, 2: {job("here")}},
			"edited-since":  {1: {job("there")}, 3: {job("here")}},
			"recurses":      {1: {job("here"), sub("recurses")}, 2: {job("there")}},
		},
		canaries: map[string]*domain.CanaryDeployment{
			"canary":       {SourceVersion: 1, TargetVersion: 2, Status: "active"},
			"rolled-back":  {SourceVersion: 1, TargetVersion: 2, Status: "rolled_back"},
			"edited-since": {SourceVersion: 1, TargetVersion: 2, Status: "rolled_back"},
		},
	}
}

func TestCheckPipelineRunsMatchesSingleChecks_ACC154(t *testing.T) {
	t.Parallel()

	fake := batchCheckFixture()
	actor := Actor{Kind: KindAPIKey, EnvironmentID: "env-a"}
	scope, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)
	runs := []*domain.PipelineRun{
		{PipelineID: "local", PipelineVersion: 1},
		{PipelineID: "mixed", PipelineVersion: 1},
		{PipelineID: "compensates", PipelineVersion: 1},
		{PipelineID: "nested", PipelineVersion: 1},
		{PipelineID: "nests-out", PipelineVersion: 1},
		{PipelineID: "cycle", PipelineVersion: 1},
		{PipelineID: "no-jobs", PipelineVersion: 1},
		{PipelineID: "parent-canary", PipelineVersion: 1},
		{PipelineID: "rolled-back", PipelineVersion: 1},
		{PipelineID: "edited-since", PipelineVersion: 1},
		{PipelineID: "gone-job", PipelineVersion: 1},
		{PipelineID: "missing", PipelineVersion: 1},
		{PipelineID: "recurses", PipelineVersion: 1},
		{PipelineID: "local", PipelineVersion: 3},
		{PipelineID: "local", PipelineVersion: 1},
		{PipelineID: "local", PipelineVersion: 1, EnvironmentID: "env-b"},
	}

	single := StartTargets{Store: fake}
	want := make([]error, len(runs))
	for i, run := range runs {
		want[i] = single.CheckPipelineRun(context.Background(), actor, run)
	}
	fake.single = batchReadCounts{}
	fake.batch = batchReadCounts{}
	got := single.CheckPipelineRuns(context.Background(), scope, actor, runs)

	for i, run := range runs {
		if want[i] == nil {
			assert.NoError(t, got[i], "run %d %s v%d", i, run.PipelineID, run.PipelineVersion)
			continue
		}
		require.Error(t, got[i], "run %d %s v%d", i, run.PipelineID, run.PipelineVersion)
		assert.ErrorIs(t, got[i], ErrForbidden, "run %d %s v%d", i, run.PipelineID, run.PipelineVersion)
		assert.Equal(t, want[i].Error(), got[i].Error(), "run %d %s v%d", i, run.PipelineID, run.PipelineVersion)
	}
	assert.Zero(t, fake.single.workflows, "the batch check must not read a workflow one by one")
	assert.Zero(t, fake.single.steps, "the batch check must not read a version's steps one by one")
	assert.Zero(t, fake.single.jobs, "the batch check must not read a job one by one")
	assert.Zero(t, fake.single.canaries, "the batch check must not read a canary one by one")
	assert.Equal(t, 2, fake.batch.workflows, "workflow reads follow the sub-workflow depth, not the workflow count")
	assert.GreaterOrEqual(t, fake.batch.steps, 1)
	assert.Equal(t, 1, fake.batch.jobs, "all jobs across the closure load in one statement")
	assert.GreaterOrEqual(t, fake.batch.canaries, 1)
}

func TestCheckPipelineRunsReadsManyWorkflowsInFixedStatements_ACC154(t *testing.T) {
	t.Parallel()

	jobs := make(map[string]string, 100)
	workflows := make(map[string]int, 100)
	steps := make(map[string]map[int][]domain.PipelineStep, 100)
	runs := make([]*domain.PipelineRun, 0, 100)
	for i := range 100 {
		id := fmt.Sprintf("wf-%03d", i)
		jobID := "job-" + id
		jobs[jobID] = "env-a"
		workflows[id] = 1
		steps[id] = map[int][]domain.PipelineStep{1: {{JobID: jobID}}}
		runs = append(runs, &domain.PipelineRun{PipelineID: id, PipelineVersion: 1})
	}
	fake := &batchStartTargetFake{jobs: jobs, pipelines: workflows, steps: steps}
	scope, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)

	got := StartTargets{Store: fake}.CheckPipelineRuns(context.Background(), scope, Actor{Kind: KindAPIKey, EnvironmentID: "env-a"}, runs)

	for i := range got {
		require.NoError(t, got[i], "run %d", i)
	}
	assert.Equal(t, 1, fake.batch.workflows)
	assert.Equal(t, 1, fake.batch.steps)
	assert.Equal(t, 1, fake.batch.jobs)
	assert.Zero(t, fake.batch.canaries, "root workflows are checked at their run version, which needs no canary")
	assert.Zero(t, fake.single)
}

func TestREST567_CheckRunReadIsTheReadCheckOfAPipelineRun(t *testing.T) {
	t.Parallel()

	actor := Actor{Kind: KindAPIKey, EnvironmentID: "env-a"}
	targets := StartTargets{Store: batchCheckFixture()}
	for _, run := range []*domain.PipelineRun{
		{PipelineID: "local", PipelineVersion: 1},
		{PipelineID: "mixed", PipelineVersion: 1},
		{PipelineID: "mixed", PipelineVersion: 1, EnvironmentID: "env-a"},
		{PipelineID: "local", PipelineVersion: 1, EnvironmentID: "env-b"},
	} {
		got := targets.CheckRunRead(context.Background(), actor, &domain.Run{
			Kind: domain.RunKindPipeline, EnvironmentID: run.EnvironmentID,
			Target: domain.RunTarget{ID: run.PipelineID, Version: run.PipelineVersion},
		})
		want := targets.CheckPipelineRunRead(context.Background(), actor, run)
		assert.Equal(t, want == nil, got == nil, "%+v", run)
	}

	for _, kind := range []domain.RunKind{domain.RunKindJob, domain.RunKindWorkflow} {
		require.NoError(t, targets.CheckRunRead(context.Background(), actor, &domain.Run{Kind: kind, EnvironmentID: "env-a"}))
		require.ErrorIs(t, targets.CheckRunRead(context.Background(), actor, &domain.Run{Kind: kind}), ErrForbidden)
		require.ErrorIs(t, targets.CheckRunRead(context.Background(), actor, &domain.Run{Kind: kind, EnvironmentID: "env-b"}), ErrForbidden)
		require.NoError(t, targets.CheckRunRead(context.Background(), Actor{Kind: KindAPIKey}, &domain.Run{Kind: kind}))
	}
}

func TestCheckPipelineRunsFallsBackToSingleChecks(t *testing.T) {
	t.Parallel()

	actor := Actor{Kind: KindAPIKey, EnvironmentID: "env-a"}
	scope, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)
	runs := []*domain.PipelineRun{
		{PipelineID: "local", PipelineVersion: 1},
		{PipelineID: "mixed", PipelineVersion: 1},
		{PipelineID: "local", PipelineVersion: 1},
	}

	failedBatch := batchCheckFixture()
	wantTargets := StartTargets{Store: failedBatch}
	want := make([]error, len(runs))
	for i, run := range runs {
		want[i] = wantTargets.CheckPipelineRun(context.Background(), actor, run)
	}

	fake := batchCheckFixture()
	fake.batchErr = errors.New("batch read unavailable")
	got := StartTargets{Store: fake}.CheckPipelineRuns(context.Background(), scope, actor, runs)
	for i := range runs {
		if want[i] == nil {
			assert.NoError(t, got[i], "run %d", i)
			continue
		}
		require.Error(t, got[i], "run %d", i)
		assert.Equal(t, want[i].Error(), got[i].Error(), "run %d", i)
	}
	assert.Positive(t, fake.single.workflows, "the fallback uses the single-run reads")
	assert.Positive(t, fake.single.jobs, "the fallback uses the single-run reads")

	broken := &batchStartTargetFake{
		err: errors.New("database unavailable"),
	}
	got = StartTargets{Store: broken}.CheckPipelineRuns(context.Background(), scope, actor, runs[:1])
	require.Len(t, got, 1)
	assert.ErrorIs(t, got[0], ErrUnavailable)
	assert.NotErrorIs(t, got[0], ErrForbidden)
}

func TestCheckPipelineRunsEnvironmentlessActorReadsNothing(t *testing.T) {
	t.Parallel()

	fake := &batchStartTargetFake{err: errors.New("must not be read")}
	scope, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)
	runs := []*domain.PipelineRun{{PipelineID: "local", PipelineVersion: 1}}
	got := StartTargets{Store: fake}.CheckPipelineRuns(context.Background(), scope, Actor{Kind: KindAPIKey}, runs)
	require.Len(t, got, 1)
	assert.NoError(t, got[0])
	assert.Zero(t, fake.single)
	assert.Zero(t, fake.batch)
}
