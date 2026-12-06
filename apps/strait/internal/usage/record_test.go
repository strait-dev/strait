package usage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRecord(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("USE-001 a run of each top-level kind adds one to the runs meter", func(t *testing.T) {
		t.Parallel()
		for _, kind := range []RunKind{RunKindJob, RunKindPipeline, RunKindWorkflow} {
			h := newHarness(t, "", ModeEnforce)
			_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: kind, Attempt: 1})
			require.NoError(t, err, kind)
			assert.EqualValues(t, 1, h.used(t, "p1", MeterRuns), kind)

			report, err := h.svc.Report(ctx, "p1", fixedNow, fixedNow.AddDate(0, 0, 1))
			require.NoError(t, err)
			assert.Equal(t, []DailyAmount{{Day: Day(fixedNow), Meter: MeterRuns, Amount: 1}}, report.Daily, kind)
		}
	})

	t.Run("USE-002 a child and a grandchild run each count, so parent plus two children is three", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		for _, kind := range []RunKind{RunKindWorkflow, RunKindChild, RunKindChild} {
			_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: kind, Attempt: 1})
			require.NoError(t, err)
		}
		assert.EqualValues(t, 3, h.used(t, "p1", MeterRuns))
	})

	t.Run("USE-003 attempts two to four of a run add nothing", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		for attempt := 1; attempt <= 4; attempt++ {
			_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: attempt})
			require.NoError(t, err)
		}
		assert.EqualValues(t, 1, h.used(t, "p1", MeterRuns))
	})

	t.Run("USE-003 a retry is never refused even when the limit is used up", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"runs_per_day":1}}`, ModeEnforce)
		_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: 1})
		require.NoError(t, err)
		_, err = h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: 2})
		assert.NoError(t, err)
	})

	t.Run("USE-004 steps never count: only run entry points write the runs meter", func(t *testing.T) {
		t.Parallel()
		// A workflow run with 200 steps and 5 activities is one AdmitRun call. The module has
		// no step or activity entry point, so the meter is one however many steps run.
		h := newHarness(t, "", ModeEnforce)
		_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindWorkflow, Attempt: 1})
		require.NoError(t, err)
		assert.EqualValues(t, 1, h.used(t, "p1", MeterRuns))
		assert.EqualValues(t, 0, h.used(t, "p1", MeterActions))
	})

	t.Run("USE-005 a replay is a new run and counts one", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: 1})
		require.NoError(t, err)
		_, err = h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindReplay, Attempt: 1})
		require.NoError(t, err)
		assert.EqualValues(t, 2, h.used(t, "p1", MeterRuns))
	})

	t.Run("USE-006 an idempotent repeat of a trigger adds nothing", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: 1})
		require.NoError(t, err)
		_, err = h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: 1, Repeat: true})
		require.NoError(t, err)
		assert.EqualValues(t, 1, h.used(t, "p1", MeterRuns))
	})

	t.Run("USE-008 a run refused by a limit is not counted", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"runs_per_day":2}}`, ModeEnforce)
		for range 2 {
			_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: 1})
			require.NoError(t, err)
		}
		_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: 1})
		require.ErrorIs(t, err, ErrOverLimit)
		assert.EqualValues(t, 2, h.used(t, "p1", MeterRuns))
	})

	t.Run("USE-009 fifty batch, scheduled, event, and dead letter runs each count once", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		for range 50 {
			_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: 1})
			require.NoError(t, err)
		}
		// A scheduled run, an event-triggered run, and a run that ends in dead_letter all
		// enter through the same call; the final state is not an input.
		for range 3 {
			_, err := h.svc.AdmitRun(ctx, nil, RunMeta{ProjectID: "p1", Kind: RunKindJob, Attempt: 1})
			require.NoError(t, err)
		}
		assert.EqualValues(t, 53, h.used(t, "p1", MeterRuns))
	})

	t.Run("USE-016 records on one day add into one row and midnight starts a new row", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, 100))
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, 50))
		h.clock.t = Day(fixedNow.AddDate(0, 0, 1))
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterComputeCost, 7))

		report, err := h.svc.Report(ctx, "p1", fixedNow, fixedNow.AddDate(0, 0, 3))
		require.NoError(t, err)
		require.Len(t, report.Daily, 2)
		assert.EqualValues(t, 150, report.Daily[0].Amount)
		assert.EqualValues(t, 7, report.Daily[1].Amount)
		assert.True(t, report.Daily[1].Day.After(report.Daily[0].Day))
	})

	t.Run("USE-019 a record for project A leaves project B unchanged", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "A", MeterTokenCost, 900))
		assert.EqualValues(t, 900, h.used(t, "A", MeterTokenCost))
		assert.EqualValues(t, 0, h.used(t, "B", MeterTokenCost))
	})

	t.Run("an unknown meter and a negative amount are rejected and zero is a no-op", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, "", ModeEnforce)
		require.Error(t, h.svc.Record(ctx, nil, "p1", Meter("bogus"), 1))
		require.Error(t, h.svc.Record(ctx, nil, "p1", MeterRuns, -1))
		require.Error(t, h.svc.Record(ctx, nil, "", MeterRuns, 1))
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 0))
		assert.EqualValues(t, 0, h.used(t, "p1", MeterRuns))
	})
}
