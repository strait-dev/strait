package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A new key is never stored with an expiry that has been reached, with or without a project maximum.
// Manual and scheduled rotation both take the expiry of the replacement from this rule.
func TestApplyAPIKeyLifetimePolicyRefusesAReachedExpiry_ACC048(t *testing.T) {
	t.Parallel()
	now := time.Now()
	for _, maxDays := range []int{0, 30} {
		for _, reached := range []time.Time{now, now.Add(-time.Hour)} {
			got, err := ApplyAPIKeyLifetimePolicy(now, &reached, maxDays)
			require.ErrorIs(t, err, ErrAPIKeyExpired)
			assert.Nil(t, got)
		}
		left := now.Add(time.Second)
		got, err := ApplyAPIKeyLifetimePolicy(now, &left, maxDays)
		require.NoError(t, err)
		assert.Equal(t, &left, got)
	}
}
