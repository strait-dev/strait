package access

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type startTargetsFake struct {
	jobs      map[string]string
	workflows map[string]int
	steps     map[string]map[int][]domain.WorkflowStep
	canaries  map[string]*domain.CanaryDeployment
	err       error
}

func (f startTargetsFake) GetJob(_ context.Context, id string) (*domain.Job, error) {
	if f.err != nil {
		return nil, f.err
	}
	environmentID, ok := f.jobs[id]
	if !ok {
		return nil, store.ErrJobNotFound
	}
	return &domain.Job{ID: id, EnvironmentID: environmentID}, nil
}

func (f startTargetsFake) GetWorkflow(_ context.Context, id string) (*domain.Workflow, error) {
	if f.err != nil {
		return nil, f.err
	}
	version, ok := f.workflows[id]
	if !ok {
		return nil, store.ErrWorkflowNotFound
	}
	return &domain.Workflow{ID: id, ProjectID: "proj-1", Version: version}, nil
}

// Slugs equal ids in this fake.
func (f startTargetsFake) GetJobBySlug(ctx context.Context, _ store.TenantScope, slug string) (*domain.Job, error) {
	return f.GetJob(ctx, slug)
}

func (f startTargetsFake) GetWorkflowBySlug(ctx context.Context, _, slug string) (*domain.Workflow, error) {
	return f.GetWorkflow(ctx, slug)
}

func (f startTargetsFake) ListStepsByWorkflowVersionScoped(_ context.Context, _ store.ProjectScope, id string, version int) ([]domain.WorkflowStep, error) {
	return f.steps[id][version], nil
}

func (f startTargetsFake) GetLatestWorkflowCanary(_ context.Context, _ store.ProjectScope, id string) (*domain.CanaryDeployment, error) {
	if canary, ok := f.canaries[id]; ok {
		return canary, nil
	}
	return nil, domain.ErrCanaryNotFound
}

func TestStartEnvironment(t *testing.T) {
	t.Parallel()

	job := func(id string) domain.WorkflowStep { return domain.WorkflowStep{JobID: id} }
	sub := func(id string) domain.WorkflowStep { return domain.WorkflowStep{SubWorkflowID: id} }
	approval := domain.WorkflowStep{StepType: domain.WorkflowStepTypeApproval}
	one := func(steps ...domain.WorkflowStep) map[int][]domain.WorkflowStep {
		return map[int][]domain.WorkflowStep{1: steps}
	}

	targets := StartTargets{Store: startTargetsFake{
		jobs: map[string]string{"here": "env-a", "there": "env-b", "nowhere": ""},
		workflows: map[string]int{
			"local": 1, "mixed": 1, "compensates": 1, "nested": 1, "nests-out": 1,
			"cycle": 1, "no-jobs": 1, "canary": 1, "gone-job": 1,
			"rolled-back": 2, "edited-since": 3,
		},
		steps: map[string]map[int][]domain.WorkflowStep{
			"local":        one(job("here"), approval),
			"mixed":        one(job("here"), job("there")),
			"compensates":  one(domain.WorkflowStep{JobID: "here", CompensationJobID: "there"}),
			"nested":       one(sub("local")),
			"nests-out":    one(job("here"), sub("mixed")),
			"cycle":        one(job("here"), sub("cycle")),
			"no-jobs":      one(approval),
			"canary":       {1: {job("here")}, 2: {job("there")}},
			"gone-job":     one(job("deleted")),
			"rolled-back":  {1: {job("there")}, 2: {job("here")}},
			"edited-since": {1: {job("there")}, 3: {job("here")}},
		},
		canaries: map[string]*domain.CanaryDeployment{
			"canary":       {SourceVersion: 1, TargetVersion: 2, Status: "active"},
			"rolled-back":  {SourceVersion: 1, TargetVersion: 2, Status: "rolled_back"},
			"edited-since": {SourceVersion: 1, TargetVersion: 2, Status: "rolled_back"},
		},
	}}
	bound := Actor{Kind: KindAPIKey, EnvironmentID: "env-a"}

	for name, tc := range map[string]struct {
		kind, id string
		allowed  bool
	}{
		"a job in the environment":                     {"job", "here", true},
		"a job in another environment":                 {"job", "there", false},
		"a job in no environment":                      {"job", "nowhere", false},
		"a job that does not exist":                    {"job", "deleted", false},
		"a workflow of jobs in the environment":        {"workflow", "local", true},
		"a workflow with one job elsewhere":            {"workflow", "mixed", false},
		"a workflow that compensates elsewhere":        {"workflow", "compensates", false},
		"a sub-workflow in the environment":            {"workflow", "nested", true},
		"a sub-workflow that reaches elsewhere":        {"workflow", "nests-out", false},
		"a workflow that nests itself":                 {"workflow", "cycle", true},
		"a workflow that runs no job":                  {"workflow", "no-jobs", false},
		"a canary version that runs elsewhere":         {"workflow", "canary", false},
		"a rolled back canary whose source is outside": {"workflow", "rolled-back", false},
		"a rolled back canary an edit has ended":       {"workflow", "edited-since", true},
		"a workflow with a job that does not exist":    {"workflow", "gone-job", false},
		"a workflow that does not exist":               {"workflow", "deleted", false},
		"a target type this check does not know about": {"pipeline", "here", false},
	} {
		t.Run("ACC-154 "+name, func(t *testing.T) {
			t.Parallel()
			err := targets.CheckEnvironment(context.Background(), bound, tc.kind, tc.id)
			if tc.allowed {
				assert.NoError(t, err)
				return
			}
			assert.ErrorIs(t, err, ErrForbidden)
		})
	}

	t.Run("steps about to be saved are checked like a stored workflow", func(t *testing.T) {
		t.Parallel()
		for name, tc := range map[string]struct {
			steps   []domain.WorkflowStep
			allowed bool
		}{
			"jobs in the environment": {[]domain.WorkflowStep{job("here"), approval}, true},
			"one job elsewhere":       {[]domain.WorkflowStep{job("here"), job("there")}, false},
			"a sub-workflow outside":  {[]domain.WorkflowStep{job("here"), sub("mixed")}, false},
			"no job at all":           {[]domain.WorkflowStep{approval}, false},
		} {
			err := targets.CheckStepsEnvironment(context.Background(), bound, tc.steps)
			if tc.allowed {
				require.NoError(t, err, name)
				continue
			}
			assert.ErrorIs(t, err, ErrForbidden, name)
		}
	})

	t.Run("a chain is checked by the slugs it names", func(t *testing.T) {
		t.Parallel()
		for name, tc := range map[string]struct {
			job     domain.Job
			allowed bool
		}{
			"no chain":                      {domain.Job{}, true},
			"a job inside":                  {domain.Job{OnCompleteTriggerJob: "here"}, true},
			"a workflow inside":             {domain.Job{OnFailureTriggerWorkflow: "local"}, true},
			"a job elsewhere":               {domain.Job{OnFailureTriggerJob: "there"}, false},
			"a workflow elsewhere":          {domain.Job{OnCompleteTriggerWorkflow: "mixed"}, false},
			"a slug that names no job":      {domain.Job{OnCompleteTriggerJob: "later"}, false},
			"a slug that names no workflow": {domain.Job{OnCompleteTriggerWorkflow: "later"}, false},
			"itself":                        {domain.Job{Slug: "new", EnvironmentID: "env-a", OnFailureTriggerJob: "new"}, true},
			"itself, saved elsewhere":       {domain.Job{Slug: "new", EnvironmentID: "env-b", OnFailureTriggerJob: "new"}, false},
		} {
			tc.job.ProjectID = "proj-1"
			err := targets.CheckChainEnvironment(context.Background(), bound, &tc.job)
			if tc.allowed {
				require.NoError(t, err, name)
				continue
			}
			assert.ErrorIs(t, err, ErrForbidden, name)
		}
	})

	t.Run("ACC-155 a rerun is checked against the version it runs", func(t *testing.T) {
		t.Parallel()
		reruns := StartTargets{Store: startTargetsFake{
			jobs:      map[string]string{"here": "env-a", "there": "env-b"},
			workflows: map[string]int{"left": 2, "arrived": 2, "recurses": 2},
			steps: map[string]map[int][]domain.WorkflowStep{
				"left":     {1: {job("there")}, 2: {job("here")}},
				"arrived":  {1: {job("here")}, 2: {job("there")}},
				"recurses": {1: {job("here"), sub("recurses")}, 2: {job("there")}},
			},
		}}
		ctx := context.Background()

		require.ErrorIs(t, reruns.CheckRunEnvironment(ctx, bound, "left", 1), ErrForbidden)
		require.NoError(t, reruns.CheckRunEnvironment(ctx, bound, "arrived", 1))
		// The sub-workflow starts as it is now, even when it is the same workflow.
		require.ErrorIs(t, reruns.CheckRunEnvironment(ctx, bound, "recurses", 1), ErrForbidden)
		require.ErrorIs(t, reruns.CheckRunEnvironment(ctx, bound, "left", 3), ErrForbidden, "a version with no job")
		assert.NoError(t, reruns.CheckRunEnvironment(ctx, Actor{Kind: KindAPIKey}, "left", 1))
	})

	t.Run("an actor bound to no environment is not checked", func(t *testing.T) {
		t.Parallel()
		unread := StartTargets{Store: startTargetsFake{err: errors.New("must not be read")}}
		assert.NoError(t, unread.CheckEnvironment(context.Background(), Actor{Kind: KindAPIKey}, "job", "there"))
	})

	t.Run("a lookup that fails is not a refusal", func(t *testing.T) {
		t.Parallel()
		broken := StartTargets{Store: startTargetsFake{err: errors.New("database unavailable")}}
		for _, kind := range []string{"job", "workflow"} {
			err := broken.CheckEnvironment(context.Background(), bound, kind, "here")
			require.ErrorIs(t, err, ErrUnavailable, kind)
			require.NotErrorIs(t, err, ErrForbidden, kind)
		}
		for _, chain := range []domain.Job{{OnCompleteTriggerJob: "here"}, {OnCompleteTriggerWorkflow: "local"}} {
			assert.ErrorIs(t, broken.CheckChainEnvironment(context.Background(), bound, &chain), ErrUnavailable)
		}
	})
}
