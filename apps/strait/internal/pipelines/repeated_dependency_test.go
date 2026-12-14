package pipelines

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

// The end of a step counts once for each dependent, so a dependent that names it twice
// must wait for one. It used to wait for two and never started.
func TestRepeatedDependencyIsWaitedForOnce(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{{StepRef: "a"}, {StepRef: "b", DependsOn: []string{"a", "a"}}}

	assert.Equal(t, 1, initialPipelineStepRuns("run", steps)[1].DepsRequired)

	retried := retryStepRuns("run", steps, map[string]domain.PipelineStepRun{"a": {StepRef: "a"}}, time.Now())
	assert.Equal(t, 1, retried[1].DepsRequired)
	assert.Equal(t, 1, retried[1].DepsCompleted)
	assert.Equal(t, domain.StepPending, retried[1].Status)
}
