package rest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTRIG050_APIExecutionWindowFollowsLocalTimeAcrossDST(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-050 a window inside the skipped hour waits for the next day", func(t *testing.T) {
		t.Parallel()
		now := time.Date(2026, time.March, 8, 5, 0, 0, 0, time.UTC) // 00:00 EST
		got, err := alignToExecutionWindow(nil, now, "* 2 * * *", "America/New_York")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, time.Date(2026, time.March, 9, 6, 0, 0, 0, time.UTC), *got)
	})
}
