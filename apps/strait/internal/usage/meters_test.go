package usage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMetersReadable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("USE-121 per-meter totals match the daily rows and units are named", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 4))
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, 2500))
		h.clock.t = fixedNow.AddDate(0, 0, 1)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 6))

		report, err := h.svc.Report(ctx, "p1", fixedNow, fixedNow.AddDate(0, 0, 2))
		require.NoError(t, err)
		totals := map[Meter]MeterTotal{}
		for _, mt := range report.Totals {
			totals[mt.Meter] = mt
		}
		assert.EqualValues(t, 10, totals[MeterRuns].Amount)
		assert.EqualValues(t, 2500, totals[MeterComputeCost].Amount)
		assert.Equal(t, "microusd", totals[MeterComputeCost].Unit)
		assert.Equal(t, "runs", totals[MeterRuns].Unit)
		assert.Len(t, report.Totals, len(Meters()))
		assert.Len(t, report.Daily, 3)
	})

	t.Run("USE-121 another project's meters are not visible", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "other", MeterRuns, 99))
		report, err := h.svc.Report(ctx, "p1", fixedNow, fixedNow.AddDate(0, 0, 1))
		require.NoError(t, err)
		assert.Empty(t, report.Daily)
		for _, mt := range report.Totals {
			assert.Zero(t, mt.Amount)
		}
	})

	t.Run("USE-121 an empty window returns zeros for every meter", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		report, err := h.svc.Report(ctx, "p1", fixedNow, fixedNow)
		require.NoError(t, err)
		require.Len(t, report.Totals, len(Meters()))
		for _, mt := range report.Totals {
			assert.Zero(t, mt.Amount)
		}
	})

	t.Run("USE-121 a reversed window and a missing project are rejected and a store failure is degraded", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		_, err := h.svc.Report(ctx, "p1", fixedNow, fixedNow.AddDate(0, 0, -3))
		require.Error(t, err)
		_, err = h.svc.Report(ctx, "", fixedNow, fixedNow)
		require.Error(t, err)
		h.store.FailWith(errors.New("down"))
		_, err = h.svc.Report(ctx, "p1", fixedNow, fixedNow.AddDate(0, 0, 1))
		require.ErrorIs(t, err, ErrServiceDegraded)
	})

	t.Run("USE-001 Report windows are UTC days regardless of the clock's zone", func(t *testing.T) {
		t.Parallel()
		zone := time.FixedZone("UTC+14", 14*3600)
		h := newHarness(t, "", ModeEnforce)
		h.clock.t = time.Date(2026, time.December, 11, 5, 0, 0, 0, zone) // still Dec 10 in UTC
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 1))
		report, err := h.svc.Report(ctx, "p1", time.Date(2026, time.December, 10, 0, 0, 0, 0, time.UTC), time.Date(2026, time.December, 11, 0, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		require.Len(t, report.Daily, 1)
		assert.Equal(t, time.Date(2026, time.December, 10, 0, 0, 0, 0, time.UTC), report.Daily[0].Day)
	})
}

func TestCountedResources(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	counter := func(n int64) func(context.Context) (int64, error) {
		return func(context.Context) (int64, error) { return n, nil }
	}

	t.Run("USE-124 a create at the limit is refused with the limit and used amount", func(t *testing.T) {
		t.Parallel()
		for _, key := range ResourceKeys() {
			h := newHarness(t, `{"default":{"`+string(key)+`":3}}`, ModeEnforce)
			require.NoError(t, h.svc.AdmitResource(ctx, nil, "p1", key, counter(2)), "one under the limit: allowed")
			err := h.svc.AdmitResource(ctx, nil, "p1", key, counter(3))
			var over *OverLimitError
			require.ErrorAs(t, err, &over, key)
			assert.EqualValues(t, 3, over.Limit)
			assert.EqualValues(t, 3, over.Used)
			assert.Equal(t, string(key), over.Kind)
			assert.True(t, over.ResetAt.IsZero(), "a counted resource has no period")
			require.ErrorIs(t, err, ErrOverLimit)
		}
	})

	t.Run("USE-125 usage over the limit refuses new creates and leaves reads alone", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"jobs":3}}`, ModeEnforce)
		err := h.svc.AdmitResource(ctx, nil, "p1", LimitJobs, counter(5))
		require.ErrorIs(t, err, ErrOverLimit)
		// Reads go through Report and Status, which never consult resource limits.
		_, err = h.svc.Report(ctx, "p1", fixedNow, fixedNow.AddDate(0, 0, 1))
		require.NoError(t, err)
	})

	t.Run("USE-126 a project with no limit is never refused and the count is not read", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		err := h.svc.AdmitResource(ctx, nil, "p1", LimitJobs, func(context.Context) (int64, error) {
			return 0, errors.New("count must not run without a limit")
		})
		require.NoError(t, err)
	})

	t.Run("USE-044 a count or lock failure fails closed so no row is written", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"jobs":3}}`, ModeEnforce)
		cause := errors.New("count failed")
		err := h.svc.AdmitResource(ctx, nil, "p1", LimitJobs, func(context.Context) (int64, error) { return 0, cause })
		require.ErrorIs(t, err, ErrServiceDegraded)
		require.ErrorIs(t, err, cause)

		h.store.FailWith(errors.New("lock failed"))
		err = h.svc.AdmitResource(ctx, nil, "p1", LimitJobs, counter(0))
		require.ErrorIs(t, err, ErrServiceDegraded)
	})

	t.Run("USE-039 warn mode allows a create past the limit and disabled mode skips it", func(t *testing.T) {
		t.Parallel()
		warn := newHarness(t, `{"default":{"jobs":1}}`, ModeWarn)
		require.NoError(t, warn.svc.AdmitResource(ctx, nil, "p1", LimitJobs, counter(1)))
		off := newHarness(t, `{"default":{"jobs":1}}`, ModeDisabled)
		require.NoError(t, off.svc.AdmitResource(ctx, nil, "p1", LimitJobs, counter(1)))
	})

	t.Run("a key that is not a counted resource is rejected", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.Error(t, h.svc.AdmitResource(ctx, nil, "p1", LimitPipelineSteps, counter(0)))
		require.Error(t, h.svc.AdmitResource(ctx, nil, "", LimitJobs, counter(0)))
	})
}

// callerTx stands for a caller's transaction, which MemoryStore ignores.
type callerTx struct{ DBTX }

func TestUsageLimitReachedAnnouncement(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	admit := func(h *harness, amount int64) error {
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, amount)
		return err
	}

	t.Run("USE-118 the use that reaches a limit announces it once and refusals do not", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"runs_per_day":3,"runs_per_month":4}}`, ModeEnforce)
		require.NoError(t, admit(h, 2))
		assert.Empty(t, h.store.reached)
		require.NoError(t, admit(h, 1))
		require.Error(t, admit(h, 1))
		assert.Equal(t, []string{"p1 runs_per_day " + fixedNow.UTC().Format(time.DateOnly)}, h.store.reached)

		h.clock.t = fixedNow.AddDate(0, 0, 1)
		require.NoError(t, admit(h, 1))
		assert.Equal(t, "p1 runs_per_month "+fixedNow.UTC().Format("2006-01"), h.store.reached[len(h.store.reached)-1])
		assert.Len(t, h.store.reached, 2)
	})

	t.Run("USE-118 warn mode announces the crossing once", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"runs_per_day":2}}`, ModeWarn)
		require.NoError(t, admit(h, 5))
		require.NoError(t, admit(h, 1))
		assert.Len(t, h.store.reached, 1)
	})

	t.Run("USE-118 the create that takes the last place announces it when the caller has a transaction", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"jobs":2}}`, ModeEnforce)
		count := func(n int64) func(context.Context) (int64, error) {
			return func(context.Context) (int64, error) { return n, nil }
		}
		require.NoError(t, h.svc.AdmitResource(ctx, callerTx{}, "p1", "jobs", count(0)))
		require.NoError(t, h.svc.AdmitResource(ctx, nil, "p1", "jobs", count(1)))
		assert.Empty(t, h.store.reached)
		require.NoError(t, h.svc.AdmitResource(ctx, callerTx{}, "p1", "jobs", count(1)))
		require.Error(t, h.svc.AdmitResource(ctx, callerTx{}, "p1", "jobs", count(2)))
		assert.Equal(t, []string{"p1 jobs "}, h.store.reached)
	})
}
