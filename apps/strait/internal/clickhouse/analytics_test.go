package clickhouse

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewAnalyticsStore(t *testing.T) {
	t.Parallel()

	st := NewAnalyticsStore(nil, nil)
	require.NotNil(t, st)
	assert.Nil(t,
		st.client,
	)
	assert.Nil(t,
		st.live,
	)
}

func TestNewAnalyticsStore_WithLiveCounter(t *testing.T) {
	t.Parallel()

	mock := &mockLiveCounter{}
	st := NewAnalyticsStore(nil, mock)
	require.NotNil(t, st.
		live,
	)
}

func TestIsShortPeriod(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from string
		to   string
		want bool
	}{
		{"1 hour", "2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z", true},
		{"24 hours", "2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z", true},
		{"25 hours", "2024-01-01T00:00:00Z", "2024-01-02T01:00:00Z", false},
		{"7 days", "2024-01-01T00:00:00Z", "2024-01-08T00:00:00Z", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			from := mustParseTime(t, tt.from)
			to := mustParseTime(t, tt.to)
			assert.Equal(t, tt.want, isShortPeriod(from, to))
		})
	}
}

// mockLiveCounter implements LiveCounter for testing.
type mockLiveCounter struct {
	totalJobs  int
	activeJobs int
	queueDepth int
}

func (m *mockLiveCounter) CountJobs(_ context.Context, _ string) (total, enabled int, err error) {
	return m.totalJobs, m.activeJobs, nil
}

func (m *mockLiveCounter) QueueDepth(_ context.Context, _ string) (int, error) {
	return m.queueDepth, nil
}

func mustParseTime(t *testing.T, s string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, s)
	require.NoError(t, err)

	return parsed
}
