package access

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// countedJobReads counts the job reads of one fake.
type countedJobReads struct {
	startTargetsFake

	reads map[string]int
}

func (f countedJobReads) GetJob(ctx context.Context, id string) (*domain.Job, error) {
	f.reads[id]++
	return f.startTargetsFake.GetJob(ctx, id)
}

// TestStartEnvironmentReadsEachJobOnce_ACC173 pins that one check reads a job once however many
// steps, versions and sub-pipelines run it, and still refuses any job outside the environment.
func TestStartEnvironmentReadsEachJobOnce_ACC173(t *testing.T) {
	t.Parallel()

	step := func(job, undo, sub string) domain.PipelineStep {
		return domain.PipelineStep{JobID: job, CompensationJobID: undo, SubPipelineID: sub}
	}
	check := func(environment string, steps ...domain.PipelineStep) (map[string]int, error) {
		fake := countedJobReads{
			jobs:      map[string]string{"one": "env-a", "two": "env-a", "there": "env-b"},
			pipelines: map[string]int{"parent": 2, "child": 1},
			steps: map[string]map[int][]domain.PipelineStep{
				"parent": {1: steps, 2: steps},
				"child":  {1: {step("one", "two", "")}},
			},
			canaries: map[string]*domain.CanaryDeployment{"parent": {SourceVersion: 1, TargetVersion: 2, TrafficPct: 50, Status: "active"}},
			reads:    map[string]int{},
		}
		err := StartTargets{Store: fake}.CheckEnvironment(context.Background(), Actor{EnvironmentID: environment}, "pipeline", "parent")
		return fake.reads, err
	}

	reads, err := check("env-a", step("one", "two", ""), step("one", "", ""), step("two", "one", "child"))
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"one": 1, "two": 1}, reads)

	for name, steps := range map[string][]domain.PipelineStep{
		"job":          {step("one", "", ""), step("there", "", "")},
		"compensation": {step("one", "", ""), step("one", "there", "")},
		"repeated":     {step("there", "", "")},
		"missing":      {step("one", "", ""), step("gone", "", "")},
	} {
		_, err := check("env-a", steps...)
		require.ErrorIs(t, err, ErrForbidden, name)
	}

	_, err = check("env-b", step("there", "", ""), step("one", "", ""))
	assert.ErrorIs(t, err, ErrForbidden, "a job read once for one environment is not trusted for another")
}
