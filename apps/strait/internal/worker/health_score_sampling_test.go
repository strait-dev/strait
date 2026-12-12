package worker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Success sampling saves writes; it must not change what the score says. An
// endpoint that fails one call in ten scored near 50, and could fall below the
// unhealthy threshold, because every failure was recorded and most successes
// were not. Runs held behind that gate expired.
func TestHealthScorer_SamplingKeepsTheFailureRate_INS120(t *testing.T) {
	t.Parallel()
	const (
		calls    = 600
		failEach = 10
	)
	ctx := context.Background()
	sampledStore, everyStore := newMockHealthScoreStore(), newMockHealthScoreStore()
	sampled := NewHealthScorer(sampledStore, WithHealthSuccessSampleInterval(time.Hour))
	every := NewHealthScorer(everyStore)

	failures := 0
	for i := 1; i <= calls; i++ {
		result := DispatchResult{
			EndpointURL:  "https://mostly-up.example.com/api",
			Success:      i%failEach != 0,
			LatencyMs:    50,
			JobTimeoutMs: 30000,
		}
		if !result.Success {
			failures++
		}
		_, err := sampled.RecordResult(ctx, result)
		require.NoError(t, err)
		_, err = every.RecordResult(ctx, result)
		require.NoError(t, err)
	}

	got, _, err := sampled.CheckHealth(ctx, "https://mostly-up.example.com/api")
	require.NoError(t, err)
	want, _, err := every.CheckHealth(ctx, "https://mostly-up.example.com/api")
	require.NoError(t, err)

	assert.InDelta(t, want.HealthScore, got.HealthScore, 0.5)
	assert.InDelta(t, want.SuccessRate, got.SuccessRate, 0.005)
	assert.InDelta(t, want.ErrorRate, got.ErrorRate, 0.005)
	assert.LessOrEqual(t, sampledStore.recordCallCount(), 2*failures+1, "sampling must still bound the writes")
}
