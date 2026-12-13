package worker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestINS041_FailureThatIsNotATimeoutIsNotCountedAsOne(t *testing.T) {
	t.Parallel()

	t.Run("INS-041 an HTTP 500 or connect refused raises error_rate, not timeout_rate", func(t *testing.T) {
		t.Parallel()
		hs := NewHealthScorer(newMockHealthScoreStore())
		score, err := hs.RecordResult(context.Background(), DispatchResult{
			EndpointURL: "https://api.example.com", Success: false, TimedOut: false, LatencyMs: 20, JobTimeoutMs: 1000,
		})
		require.NoError(t, err)
		assert.Zero(t, score.TimeoutRate)
		assert.Greater(t, score.ErrorRate, 0.0)
	})

	t.Run("INS-041 a timeout raises timeout_rate, not error_rate", func(t *testing.T) {
		t.Parallel()
		hs := NewHealthScorer(newMockHealthScoreStore())
		score, err := hs.RecordResult(context.Background(), DispatchResult{
			EndpointURL: "https://api.example.com", Success: false, TimedOut: true, LatencyMs: 1000, JobTimeoutMs: 1000,
		})
		require.NoError(t, err)
		assert.Greater(t, score.TimeoutRate, 0.0)
		assert.Zero(t, score.ErrorRate)
	})

	t.Run("INS-041 an endpoint that only returns 500 still becomes unhealthy", func(t *testing.T) {
		t.Parallel()
		hs := NewHealthScorer(newMockHealthScoreStore())
		ctx := context.Background()
		for range 80 {
			_, err := hs.RecordResult(ctx, DispatchResult{EndpointURL: "https://down.example.com", Success: false, JobTimeoutMs: 1000})
			require.NoError(t, err)
		}
		_, allowed, err := hs.CheckHealth(ctx, "https://down.example.com")
		require.NoError(t, err)
		assert.False(t, allowed)
	})

	t.Run("INS-041 a success raises neither rate", func(t *testing.T) {
		t.Parallel()
		hs := NewHealthScorer(newMockHealthScoreStore())
		score, err := hs.RecordResult(context.Background(), DispatchResult{
			EndpointURL: "https://ok.example.com", Success: true, LatencyMs: 10, JobTimeoutMs: 1000,
		})
		require.NoError(t, err)
		assert.Zero(t, score.TimeoutRate)
		assert.Zero(t, score.ErrorRate)
	})
}
