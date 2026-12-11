package store

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// SetAPIKeyTouchCooldownForTest overrides the throttle window for a single
// test. The previous value is restored via t.Cleanup.
func SetAPIKeyTouchCooldownForTest(t *testing.T, d time.Duration) {
	t.Helper()
	prev := time.Duration(apiKeyTouches.window.Load())
	apiKeyTouches.SetWindow(d)
	t.Cleanup(func() { apiKeyTouches.SetWindow(prev) })
}

// ClearAPIKeyTouchCacheForTest resets what the throttle remembers.
func ClearAPIKeyTouchCacheForTest(t *testing.T) {
	t.Helper()
	apiKeyTouches.entries.Range(func(id, _ any) bool {
		apiKeyTouches.entries.Delete(id)
		return true
	})
	apiKeyTouches.size.Store(0)
}

//nolint:paralleltest // reads the package throttle window that SetAPIKeyTouchCooldownForTest overrides
func TestAPIKeyTouchThrottle_DefaultCooldownIs60s(t *testing.T) {
	require.Equal(t, 60*time.Second, time.Duration(apiKeyTouches.window.Load()))
}
