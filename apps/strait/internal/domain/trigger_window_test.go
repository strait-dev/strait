package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateTriggerWindows(t *testing.T) {
	t.Parallel()

	require.NoError(t, ValidateTriggerWindows(MaxTriggerWindowSecs, 0))
	require.NoError(t, ValidateTriggerWindows(0, MaxTriggerWindowSecs))

	for field, err := range map[string]error{
		"debounce_window_secs": ValidateTriggerWindows(MaxTriggerWindowSecs+1, 0),
		"batch_window_secs":    ValidateTriggerWindows(0, MaxTriggerWindowSecs+1),
	} {
		var tooLong *TriggerWindowError
		require.ErrorAs(t, err, &tooLong, field)
		assert.Equal(t, field, tooLong.Field)
		assert.Equal(t, MaxTriggerWindowSecs+1, tooLong.Secs)
	}
}
