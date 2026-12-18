package insights

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// jobWindows answers the detector from memory, in pages, and keeps what it was asked.
type jobWindows struct {
	windows     []store.JobRunWindow
	hours       map[string][]store.JobRunWindow
	err         error
	since       time.Time
	from, until time.Time
}

func (f *jobWindows) ListBusyJobWindows(
	_ context.Context, _ store.SystemScope, since time.Time, _ int, after string, limit int,
) ([]store.JobRunWindow, error) {
	f.since = since
	rest := lo.Filter(f.windows, func(w store.JobRunWindow, _ int) bool { return w.JobID > after })
	return rest[:min(limit, len(rest))], f.err
}

func (f *jobWindows) ListJobHours(
	_ context.Context, _ store.SystemScope, jobIDs []string, from, until time.Time,
) ([]store.JobRunWindow, error) {
	f.from, f.until = from, until
	return lo.FlatMap(jobIDs, func(id string, _ int) []store.JobRunWindow { return f.hours[id] }), nil
}

// usualHours is count hours of a job with the runs, failures and p95 of hour i.
func usualHours(job string, count int, hour func(i int) (runs, failed int64, p95 float64)) []store.JobRunWindow {
	return lo.Times(count, func(i int) store.JobRunWindow {
		runs, failed, p95 := hour(i)
		return store.JobRunWindow{JobID: job, Runs: runs, Failed: failed, P95DurationSecs: p95}
	})
}

func TestINS085_JobAnomaly(t *testing.T) {
	t.Parallel()
	detect := func(t *testing.T, window store.JobRunWindow, hours []store.JobRunWindow) []JobAlert {
		t.Helper()
		window.JobID, window.ProjectID = "job-1", "proj-1"
		alerts, err := DetectJobAnomalies(context.Background(),
			&jobWindows{windows: []store.JobRunWindow{window}, hours: map[string][]store.JobRunWindow{"job-1": hours}},
			store.NewSystemScope("test"), time.Now())
		require.NoError(t, err)
		return alerts
	}
	steady := usualHours("job-1", 48, func(int) (int64, int64, float64) { return 100, 0, 10 })
	// The failure rate is 0.1 or 0.3 in turns, an average of 0.2 with a deviation of 0.1. The p95 is 8 or 12.
	moving := usualHours("job-1", 48, func(i int) (int64, int64, float64) {
		if i%2 == 0 {
			return 100, 10, 8
		}
		return 100, 30, 12
	})

	for name, tc := range map[string]struct {
		window store.JobRunWindow
		hours  []store.JobRunWindow
		want   []string
	}{
		"INS-085 a failure rate past the smallest margin of a steady job alerts": {
			window: store.JobRunWindow{Runs: 100, Failed: 11, P95DurationSecs: 10}, hours: steady, want: []string{JobMetricFailureRate},
		},
		"INS-085 a failure rate at the limit does not": {
			window: store.JobRunWindow{Runs: 100, Failed: 10, P95DurationSecs: 10}, hours: steady,
		},
		"INS-085 a p95 past half again the average of a steady job alerts": {
			window: store.JobRunWindow{Runs: 100, P95DurationSecs: 15.1}, hours: steady, want: []string{JobMetricP95DurationSecs},
		},
		"INS-085 a p95 at the limit does not": {
			window: store.JobRunWindow{Runs: 100, P95DurationSecs: 15}, hours: steady,
		},
		"INS-085 a job that moves has a wider range": {
			window: store.JobRunWindow{Runs: 100, Failed: 49, P95DurationSecs: 15.9}, hours: moving,
		},
		"INS-085 three deviations over the average alerts": {
			window: store.JobRunWindow{Runs: 100, Failed: 51, P95DurationSecs: 16.1}, hours: moving,
			want: []string{JobMetricFailureRate, JobMetricP95DurationSecs},
		},
		"INS-085 a fall does not alert": {
			window: store.JobRunWindow{Runs: 100, Failed: 0, P95DurationSecs: 0.1}, hours: moving,
		},
		"INS-085 a job with fewer than 24 hours of history does not alert": {
			window: store.JobRunWindow{Runs: 100, Failed: 100, P95DurationSecs: 900}, hours: steady[:23],
		},
		"INS-085 an hour with few runs is not history": {
			window: store.JobRunWindow{Runs: 100, Failed: 100, P95DurationSecs: 900},
			hours:  usualHours("job-1", 48, func(int) (int64, int64, float64) { return 4, 0, 10 }),
		},
		"INS-085 a quick job may take under a second longer": {
			window: store.JobRunWindow{Runs: 100, P95DurationSecs: 1},
			hours:  usualHours("job-1", 48, func(int) (int64, int64, float64) { return 100, 0, 0.05 }),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			alerts := detect(t, tc.window, tc.hours)
			assert.ElementsMatch(t, tc.want, lo.Map(alerts, func(a JobAlert, _ int) string { return a.Metric }))
		})
	}

	t.Run("INS-085 an alert says what the figure is, usually is and may be", func(t *testing.T) {
		t.Parallel()
		health := 42.0
		alerts := detect(t, store.JobRunWindow{Runs: 100, Failed: 50, P95DurationSecs: 10, EndpointHealth: &health}, steady)
		assert.Equal(t, []JobAlert{{
			ProjectID: "proj-1", Excess: 5,
			JobID: "job-1", Metric: JobMetricFailureRate, Value: 0.5, Average: 0, Limit: 0.1, Runs: 100, EndpointHealth: &health,
		}}, alerts)
	})

	t.Run("INS-085 every page is judged, the worst first, against whole hours before the window", func(t *testing.T) {
		t.Parallel()
		reader := &jobWindows{hours: map[string][]store.JobRunWindow{}}
		for i := range jobDetectorPage + 1 {
			id := fmt.Sprintf("job-%04d", i)
			reader.windows = append(reader.windows, store.JobRunWindow{JobID: id, Runs: 1000, Failed: int64(200 + i)})
			reader.hours[id] = usualHours(id, 24, func(int) (int64, int64, float64) { return 100, 0, 0 })
		}
		now := time.Date(2026, 3, 4, 5, 37, 0, 0, time.UTC)
		alerts, err := DetectJobAnomalies(context.Background(), reader, store.NewSystemScope("test"), now)
		require.NoError(t, err)
		require.Len(t, alerts, jobDetectorPage+1)
		assert.Equal(t, fmt.Sprintf("job-%04d", jobDetectorPage), alerts[0].JobID)
		assert.Equal(t, "job-0000", alerts[len(alerts)-1].JobID)
		assert.Equal(t, time.Date(2026, 3, 4, 4, 35, 0, 0, time.UTC), reader.since)
		assert.Equal(t, time.Date(2026, 3, 4, 4, 0, 0, 0, time.UTC), reader.until)
		assert.Equal(t, 7*24*time.Hour, reader.until.Sub(reader.from))
	})

	t.Run("INS-085 a failed read is an error", func(t *testing.T) {
		t.Parallel()
		refused := errors.New("refused")
		_, err := DetectJobAnomalies(context.Background(), &jobWindows{err: refused}, store.NewSystemScope("test"), time.Now())
		require.ErrorIs(t, err, refused)
	})
}
