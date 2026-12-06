package usage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRESTRateLimit(t *testing.T) {
	t.Parallel()
	const cfg = `{"default":{"rest_requests_per_minute":600},"projects":{"p1":{"rest_requests_per_minute":120},"open":{"rest_requests_per_minute":"unlimited"}}}`

	t.Run("USE-052 REST-106 the project value applies before the instance default", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, cfg, ModeEnforce)
		assert.Equal(t, RateLimit{Limited: true, PerMinute: 120}, h.svc.RESTRateLimit("p1", 0))
		assert.Equal(t, RateLimit{Limited: true, PerMinute: 600}, h.svc.RESTRateLimit("p2", 0), "the instance default is only a fallback")
	})

	t.Run("USE-052 REST-107 a project with no limit and no default is not throttled", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		assert.Equal(t, RateLimit{}, h.svc.RESTRateLimit("p1", 0))
	})

	t.Run("USE-052 REST-107 unlimited for a project switches limiting off despite the default", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, cfg, ModeEnforce)
		assert.Equal(t, RateLimit{}, h.svc.RESTRateLimit("open", 0))
	})

	t.Run("USE-052 REST-108 a key limit above the project value is clamped and below it is kept", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, cfg, ModeEnforce)
		assert.EqualValues(t, 120, h.svc.RESTRateLimit("p1", 5000).PerMinute)
		assert.EqualValues(t, 30, h.svc.RESTRateLimit("p1", 30).PerMinute)
		assert.EqualValues(t, 120, h.svc.RESTRateLimit("p1", 120).PerMinute)
	})

	t.Run("USE-052 a key limit still applies when the project has no limit", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		assert.Equal(t, RateLimit{Limited: true, PerMinute: 40}, h.svc.RESTRateLimit("p1", 40))
	})

	t.Run("USE-039 disabled mode never limits", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, cfg, ModeDisabled)
		assert.Equal(t, RateLimit{}, h.svc.RESTRateLimit("p1", 10))
	})
}

func TestUsageHeaders(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("REST-114 status shows the project limit and the remaining runs", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"runs_per_day":10,"runs_per_month":100}}`, ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 7))
		statuses, err := h.svc.Status(ctx, "p1", MeterRuns)
		require.NoError(t, err)
		require.Len(t, statuses, 2)

		tight, ok := Tightest(statuses)
		require.True(t, ok)
		assert.Equal(t, PeriodDay, tight.Period)
		assert.EqualValues(t, 10, tight.Limit)
		assert.EqualValues(t, 3, tight.Remaining)
		assert.Equal(t, WindowAt(PeriodDay, fixedNow).End, tight.ResetAt)
	})

	t.Run("REST-114 remaining never goes below zero and a project with no limit has no header", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"projects":{"p1":{"runs_per_day":2}}}`, ModeWarn)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 9))
		statuses, err := h.svc.Status(ctx, "p1", MeterRuns)
		require.NoError(t, err)
		require.Len(t, statuses, 1)
		assert.Zero(t, statuses[0].Remaining)

		none, err := h.svc.Status(ctx, "p2", MeterRuns)
		require.NoError(t, err)
		_, ok := Tightest(none)
		assert.False(t, ok)
	})
}
