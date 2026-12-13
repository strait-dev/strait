package store

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// histogramOf bins durations the way a fold writes them and a read merges them.
func histogramOf(secs ...float64) durationHistogram {
	now := time.Now()
	samples := make([]JobRunSample, len(secs))
	for i, s := range secs {
		d := time.Duration(s * float64(time.Second))
		samples[i] = JobRunSample{ProjectID: "p", JobID: "j", CreatedAt: now, State: domain.RunStateCompleted, Duration: &d}
	}
	var h durationHistogram
	for _, row := range jobStatsDeltas(samples, now) {
		if int64(row.spanSecs) == int64(jobStatsHourSpan/time.Second) {
			h.add(row.bin, row.runs, row.sum, row.min, row.max)
		}
	}
	slices.SortFunc(h.bins, func(a, b durationBin) int { return int(a.bin) - int(b.bin) })
	return h
}

// exactPercentile is PERCENTILE_CONT over sorted values.
func exactPercentile(sorted []float64, q float64) float64 {
	rank := q * float64(len(sorted)-1)
	below := int(rank)
	if below+1 >= len(sorted) {
		return sorted[below]
	}
	return sorted[below] + (rank-float64(below))*(sorted[below+1]-sorted[below])
}

func TestJobStatsPercentiles(t *testing.T) {
	t.Parallel()

	t.Run("INS-052 durations far apart give the exact percentile", func(t *testing.T) {
		t.Parallel()
		h := histogramOf(50, 10, 40, 20, 30)

		assert.InDelta(t, 48, h.percentile(0.95), 1e-9)
		assert.InDelta(t, 49.6, h.percentile(0.99), 1e-9)
		assert.InDelta(t, 150, h.sum, 1e-9)
	})

	t.Run("INS-052 one run is its own percentile", func(t *testing.T) {
		t.Parallel()
		h := histogramOf(7)

		assert.InDelta(t, 7, h.percentile(0.95), 1e-9)
		assert.InDelta(t, 7, h.percentile(0.99), 1e-9)
	})

	t.Run("RUNS-133 a binned percentile is within five percent of the exact one", func(t *testing.T) {
		t.Parallel()
		random := rand.New(rand.NewPCG(1, 2))
		for _, scale := range []float64{0.004, 0.25, 12, 900, 40_000} {
			for _, count := range []int{3, 20, 500, 20_000} {
				secs := make([]float64, count)
				for i := range secs {
					secs[i] = scale * (0.2 + random.ExpFloat64())
				}
				h := histogramOf(secs...)
				slices.Sort(secs)
				for _, q := range []float64{0.95, 0.99} {
					want := exactPercentile(secs, q)
					require.InEpsilon(t, want, h.percentile(q), jobStatsBinRatio-1,
						"scale %v, count %d, q %v", scale, count, q)
				}
			}
		}
	})
}

func TestJobStatsDeltas(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 3, 10, 12, 34, 56, 0, time.UTC)
	short := 2 * time.Second

	t.Run("INS-052 runs of one bucket, outcome and bin share a row per bucket width", func(t *testing.T) {
		t.Parallel()
		sample := JobRunSample{ProjectID: "p", JobID: "j", CreatedAt: now, State: domain.RunStateCompleted, Duration: &short}

		rows := jobStatsDeltas([]JobRunSample{sample, sample}, now)

		require.Len(t, rows, 2)
		assert.Equal(t, int32(300), rows[0].spanSecs)
		assert.Equal(t, time.Date(2026, 3, 10, 12, 30, 0, 0, time.UTC), rows[0].bucket)
		assert.Equal(t, int32(3600), rows[1].spanSecs)
		assert.Equal(t, time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC), rows[1].bucket)
		for _, row := range rows {
			assert.Equal(t, int64(2), row.runs)
			assert.InDelta(t, 4, row.sum, 1e-9)
		}
	})

	t.Run("INS-052 a run created before a bucket width is kept gets no row of that width", func(t *testing.T) {
		t.Parallel()
		old := JobRunSample{ProjectID: "p", JobID: "j", CreatedAt: now.Add(-72 * time.Hour), State: domain.RunStateExpired}
		ancient := old
		ancient.CreatedAt = now.Add(-40 * 24 * time.Hour)

		rows := jobStatsDeltas([]JobRunSample{old, ancient}, now)

		require.Len(t, rows, 1)
		assert.Equal(t, int32(3600), rows[0].spanSecs)
		assert.Equal(t, jobStatsNoDuration, rows[0].bin)
	})

	t.Run("INS-052 a run that has not finished gets no row", func(t *testing.T) {
		t.Parallel()
		running := JobRunSample{ProjectID: "p", JobID: "j", CreatedAt: now, State: domain.RunStateRunning}

		assert.Empty(t, jobStatsDeltas([]JobRunSample{running}, now))
	})

	t.Run("INS-052 a dead lettered run is crashed or failed by its reason", func(t *testing.T) {
		t.Parallel()
		for reason, want := range map[string]string{
			"crash": outcomeCrashed, "system_error": outcomeCrashed,
			"job_error": outcomeFailed, "non_retryable": outcomeFailed, "unreachable": outcomeFailed,
		} {
			got, ok := runOutcome(domain.RunStateDeadLetter, reason)
			assert.True(t, ok)
			assert.Equal(t, want, got, reason)
		}
	})
}

func TestJobStatsEdges(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 3, 10, 12, 34, 56, 0, time.UTC)
	at := func(day, hour, minute int) time.Time { return time.Date(2026, 3, day, hour, minute, 0, 0, time.UTC) }

	for name, tt := range map[string]struct {
		window             time.Duration
		hourFrom, fineFrom time.Time
	}{
		"INS-052 a day is cut to five minutes":   {window: 24 * time.Hour, hourFrom: at(9, 13, 0), fineFrom: at(9, 12, 30)},
		"INS-052 an hour is cut to five minutes": {window: time.Hour, hourFrom: at(10, 12, 0), fineFrom: at(10, 11, 30)},
		"INS-052 a week is cut to the hour":      {window: 7 * 24 * time.Hour, hourFrom: at(3, 12, 0), fineFrom: at(3, 12, 0)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hourFrom, fineFrom := jobStatsEdges(now.Add(-tt.window), now)

			assert.Equal(t, tt.hourFrom, hourFrom)
			assert.Equal(t, tt.fineFrom, fineFrom)
		})
	}
}
