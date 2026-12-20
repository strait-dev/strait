package rest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
)

// A canary is kept in the form the store reads, in nanoseconds, and is asked for and answered in seconds and
// milliseconds. A canary that was stored before reads the same.
func TestREST581_ACanaryTakesAndAnswersSecondsAndMilliseconds(t *testing.T) {
	t.Parallel()
	asked := &AutoPromoteConfig{Enabled: true, Steps: []int{10, 100}, IntervalSecs: 900, FailureRateThreshold: 5, LatencyP99ThresholdMs: 1500}
	stored := pipelines.MarshalAutoPromoteConfig(asked.stored())
	assert.JSONEq(t, `{"enabled":true,"steps":[10,100],"interval":900000000000,"failure_rate_threshold":5,"latency_p99_threshold":1500000000}`, string(stored))

	answer, err := publicCanary(&domain.CanaryDeployment{ID: "c", AutoPromote: stored})
	require.NoError(t, err)
	assert.JSONEq(t, `{"enabled":true,"steps":[10,100],"interval_secs":900,"failure_rate_threshold":5,"latency_p99_threshold_ms":1500}`, string(answer.AutoPromote))

	none, err := publicCanary(&domain.CanaryDeployment{ID: "c"})
	require.NoError(t, err)
	assert.Nil(t, none.AutoPromote)

	for _, wrong := range []AutoPromoteConfig{{IntervalSecs: -1}, {IntervalSecs: 30*24*60*60 + 1}, {LatencyP99ThresholdMs: int64(24*time.Hour/time.Millisecond) + 1}} {
		req := &CreateCanaryDeploymentRequest{SourceVersion: 1, TargetVersion: 2, AutoPromote: &wrong}
		assert.Error(t, validateCreateCanaryDeploymentRequest(req), "%+v", wrong)
	}
}
