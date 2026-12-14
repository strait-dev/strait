package main

import (
	"cmp"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seriesOf is a report over one metric, one reading each.
func seriesOf(name string, values ...float64) *healthReport {
	samples := make([]healthSample, len(values))
	for i, v := range values {
		samples[i] = healthSample{AtSecs: float64(5 * i), Values: map[string]float64{name: v}}
	}
	return newHealthReport(samples, nil)
}

func TestHealthJudge(t *testing.T) {
	t.Parallel()

	limits := healthLimits{"runs.dead": {Rise: 100, Ratio: 1.5, Max: 5000}, "queue.wait_p99_ms": {Rise: 100, Ratio: 1.5}}
	// each repeats the values, one after the other, n times.
	each := func(n int, values ...float64) []float64 {
		out := make([]float64, 0, n*len(values))
		for _, v := range values {
			out = append(out, slices.Repeat([]float64{v}, n)...)
		}
		return out
	}
	tooth := []float64{0, 200, 400, 600, 800, 1000, 1200, 1400, 1600, 1800, 2000, 2200}
	tests := map[string]struct {
		metric  string
		values  []float64
		verdict string
		failure string
	}{
		"LOAD-040 a series that rises fails": {
			values: each(12, 1000, 1500, 2000), verdict: healthFail, failure: "runs.dead rose from 1000 to 2000",
		},
		"LOAD-040 a flat series passes": {
			values: slices.Repeat([]float64{1000, 1010, 990, 1005}, 9), verdict: healthPass,
		},
		"LOAD-040 a series that falls passes": {
			values: each(12, 2000, 1500, 1000), verdict: healthPass,
		},
		"LOAD-040 a sawtooth of writes and vacuums passes": {
			values: slices.Repeat(tooth, 3), verdict: healthPass,
		},
		"LOAD-040 a sawtooth read from the middle of a tooth passes": {
			values: slices.Repeat(tooth, 4)[7:43], verdict: healthPass,
		},
		"LOAD-040 the first tooth alone is too short to judge": {
			values: tooth, verdict: healthTooShort,
		},
		"LOAD-040 a wait is judged on a minute": {
			metric: "queue.wait_p99_ms", values: each(4, 50, 200, 900), verdict: healthFail, failure: "queue.wait_p99_ms rose from 50 to 900",
		},
		"LOAD-040 a small number may double": {
			values: each(12, 10, 20, 40), verdict: healthPass,
		},
		"LOAD-040 a large number may move by its noise": {
			values: each(12, 4000, 4200, 4400), verdict: healthPass,
		},
		"LOAD-040 a level over the maximum fails though it is flat": {
			values: each(36, 6000), verdict: healthFail, failure: "runs.dead is 6000, over its limit of 5000",
		},
		"LOAD-040 one high reading does not fail": {
			values: append(each(35, 1000), 9000), verdict: healthPass,
		},
		"LOAD-040 a short series over the maximum still fails": {
			values: []float64{1000, 6000, 6000}, verdict: healthFail, failure: "runs.dead is 6000, over its limit of 5000",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rep := seriesOf(cmp.Or(tc.metric, "runs.dead"), tc.values...)

			rep.judge(limits)

			assert.Equal(t, tc.verdict, rep.Verdict)
			if tc.failure == "" {
				assert.Empty(t, rep.Failures)
			} else {
				assert.Equal(t, []string{tc.failure}, rep.Failures)
			}
		})
	}

	t.Run("LOAD-040 a metric the database does not have is not judged", func(t *testing.T) {
		t.Parallel()

		rep := seriesOf("job_runs.dead", 1, 2, 3)

		rep.judge(limits)

		assert.Equal(t, healthTooShort, rep.Verdict)
	})

	t.Run("LOAD-040 a step that broke is measured and not judged", func(t *testing.T) {
		t.Parallel()

		out := stepOut{Held: false, Health: seriesOf("runs.dead", 6000, 6000, 6000)}

		out.judgeHealth(area{Kind: kindRate}, limits)

		assert.Equal(t, healthNotHeld, out.Health.Verdict)
		assert.Empty(t, out.Health.Failures)
	})

	t.Run("LOAD-040 the wait for a claim fails a rate and not a burst", func(t *testing.T) {
		t.Parallel()

		limits := healthLimits{healthWaitMetric: {Max: 1000}, "runs.dead": {Max: 5000}}
		waits := func() stepOut { return stepOut{Held: true, Health: seriesOf(healthWaitMetric, 2000, 2000)} }
		rate, burst := waits(), waits()
		dead := stepOut{Held: true, Health: seriesOf("runs.dead", 6000, 6000)}

		rate.judgeHealth(area{Kind: kindRate}, limits)
		burst.judgeHealth(area{Kind: kindBurst}, limits)
		dead.judgeHealth(area{Kind: kindBurst}, limits)

		assert.Equal(t, healthFail, rate.Health.Verdict)
		assert.Empty(t, burst.Health.Failures)
		assert.Equal(t, healthFail, dead.Health.Verdict, "a burst still fails on every other limit")
		assert.Contains(t, limits, healthWaitMetric, "the limits are shared by every step")
	})
}

func TestHealthLimits(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-040 the built-in thresholds are valid", func(t *testing.T) {
		t.Parallel()

		limits, err := loadHealthLimits("")

		require.NoError(t, err)
		assert.NotEmpty(t, limits)
	})

	t.Run("LOAD-040 a file that is not there is an error", func(t *testing.T) {
		t.Parallel()

		_, err := loadHealthLimits(filepath.Join(t.TempDir(), "none.json"))

		assert.Error(t, err)
	})

	refused := map[string]string{
		"no metric":            `{}`,
		"a misspelled limit":   `{"runs.dead": {"raise": 1, "ratio": 2}}`,
		"a limit of nothing":   `{"runs.dead": {"rise": 5}}`,
		"a negative threshold": `{"runs.dead": {"rise": -5, "ratio": 2}}`,
		"something else":       `[]`,
	}
	for name, data := range refused {
		t.Run("LOAD-040 refuses "+name, func(t *testing.T) {
			t.Parallel()

			_, err := parseHealthLimits([]byte(data))

			assert.Error(t, err)
		})
	}
}

func TestHealthGate(t *testing.T) {
	t.Parallel()

	failures := []healthFailure{{Binary: "master", Load: "01-http-runs at 50", Why: []string{"runs.dead rose from 1 to 9"}}}

	t.Run("LOAD-040 a failure of any binary fails the run", func(t *testing.T) {
		t.Parallel()

		err := healthGate(failures, nil)

		require.ErrorIs(t, err, errHealth)
		assert.ErrorContains(t, err, "01-http-runs at 50 on master: runs.dead rose from 1 to 9")
	})

	t.Run("LOAD-040 a binary that is not gated does not fail the run", func(t *testing.T) {
		t.Parallel()

		assert.NoError(t, healthGate(failures, map[string]bool{"v2-final": true}))
	})

	t.Run("LOAD-040 a cell names the steps that failed", func(t *testing.T) {
		t.Parallel()

		cr := &cellResult{Area: "01-http-runs", Unit: "triggers/s", Config: "default", Binary: "v2-final", Steps: []stepOut{
			{Load: 50, Held: true, Health: &healthReport{Verdict: healthPass}},
			{Load: 100, Held: true, Health: &healthReport{Verdict: healthFail, Failures: []string{"runs.dead rose"}}},
			{Load: 200},
		}}

		assert.Equal(t, []healthFailure{{Binary: "v2-final", Load: "01-http-runs (default, round 1) at 100 triggers/s", Why: []string{"runs.dead rose"}}},
			cr.healthFailures())
	})
}

func TestUndefinedInDatabase(t *testing.T) {
	t.Parallel()

	assert.False(t, undefinedInDatabase(errors.New("the connection is gone")), "LOAD-040 only a missing table leaves a number out")
}
