//go:build loadtest

package loadtest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The duration a scenario states is the one its ramp keeps, so the report and the
// docs that quote it do not drift from what the run does.
func TestQuickValidationStatesItsRamp(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-036 the quick validation lasts what its ramp allows", func(t *testing.T) {
		t.Parallel()
		scenario := QuickValidation()
		require.NotNil(t, scenario.RampConfig)
		assert.Equal(t, 5*time.Second, scenario.RampConfig.StepInterval)
		assert.Equal(t, 3*time.Minute, scenario.RampConfig.StopCondition.MaxDuration)
		assert.Equal(t, scenario.RampConfig.StopCondition.MaxDuration, scenario.Duration)
	})
}
