package insights

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"strait/internal/store"
)

// JobWindowReader is the read access the job detector needs: how the runs of jobs ended. *store.Queries is one.
type JobWindowReader interface {
	ListBusyJobWindows(ctx context.Context, system store.SystemScope, since time.Time, minRuns int, afterJobID string, limit int) ([]store.JobRunWindow, error)
	ListJobHours(ctx context.Context, system store.SystemScope, jobIDs []string, from, until time.Time) ([]store.JobRunWindow, error)
}

var _ JobWindowReader = (*store.Queries)(nil)

// The figures of a job an alert can be about.
const (
	JobMetricFailureRate     = "failure_rate"
	JobMetricP95DurationSecs = "p95_duration_secs"
)

const (
	// jobWindowSpan is the recent time a job is judged on. Its runs are counted by when they were created.
	jobWindowSpan = time.Hour
	// jobWindowStep is the shortest span run_stats keeps, and where a window starts.
	jobWindowStep = 5 * time.Minute
	// jobWindowMinRuns is how many ended runs make a window worth judging.
	jobWindowMinRuns = 20

	// jobBaselineSpan is how far back a job's usual range is read from.
	jobBaselineSpan = 7 * 24 * time.Hour
	// jobBaselineMinRuns is how many runs an hour must have to count in the baseline, and jobBaselineMinHours
	// how many such hours a baseline needs.
	jobBaselineMinRuns  = 5
	jobBaselineMinHours = 24

	// jobDeviations is how many standard deviations over its average a figure may be.
	jobDeviations = 3
	// The smallest distance to the limit. A job that never fails, or always takes the same time, has a deviation
	// of zero, and one failed run must not raise an alert.
	minFailureRateMargin   = 0.1
	minDurationMarginRatio = 0.5
	minDurationMarginSecs  = 1

	jobDetectorPage = 500
)

// JobAlert is an anomaly of a job of a project.
type JobAlert struct {
	store.JobAnomaly

	ProjectID string
	// Excess is how many times the distance from the average to the limit the figure is from the average. It
	// orders alerts about different figures.
	Excess float64
}

// DetectJobAnomalies compares the runs of the last hour of every busy job with the hours of the 7 days before,
// and returns an alert for each figure over its limit, the worst first. Only a rise raises an alert. A job with
// too little history raises none.
func DetectJobAnomalies(ctx context.Context, reader JobWindowReader, system store.SystemScope, now time.Time) ([]JobAlert, error) {
	since := now.Add(-jobWindowSpan).Truncate(jobWindowStep)
	until := since.Truncate(time.Hour)
	var (
		alerts []JobAlert
		after  string
	)
	for {
		windows, err := reader.ListBusyJobWindows(ctx, system, since, jobWindowMinRuns, after, jobDetectorPage)
		if err != nil {
			return nil, fmt.Errorf("detect job anomalies: %w", err)
		}
		if len(windows) == 0 {
			break
		}
		baselines, err := readBaselines(ctx, reader, system, windows, until)
		if err != nil {
			return nil, fmt.Errorf("detect job anomalies: %w", err)
		}
		for i := range windows {
			alerts = append(alerts, judgeJob(windows[i], baselines[windows[i].JobID])...)
		}
		if len(windows) < jobDetectorPage {
			break
		}
		after = windows[len(windows)-1].JobID
	}
	slices.SortStableFunc(alerts, func(a, b JobAlert) int { return cmp.Compare(b.Excess, a.Excess) })
	return alerts, nil
}

// readBaselines returns, by job, the hours before until that count as the usual range of the jobs of the windows.
func readBaselines(
	ctx context.Context, reader JobWindowReader, system store.SystemScope, windows []store.JobRunWindow, until time.Time,
) (map[string][]store.JobRunWindow, error) {
	jobIDs := make([]string, len(windows))
	for i := range windows {
		jobIDs[i] = windows[i].JobID
	}
	hours, err := reader.ListJobHours(ctx, system, jobIDs, until.Add(-jobBaselineSpan), until)
	if err != nil {
		return nil, err
	}
	baselines := make(map[string][]store.JobRunWindow, len(windows))
	for i := range hours {
		if hours[i].Runs >= jobBaselineMinRuns {
			baselines[hours[i].JobID] = append(baselines[hours[i].JobID], hours[i])
		}
	}
	return baselines, nil
}

// judgeJob returns the alerts of one job's window against its usual hours.
func judgeJob(window store.JobRunWindow, hours []store.JobRunWindow) []JobAlert {
	failureRates := make([]float64, 0, len(hours))
	durations := make([]float64, 0, len(hours))
	for i := range hours {
		failureRates = append(failureRates, failureRate(hours[i]))
		if hours[i].P95DurationSecs > 0 {
			durations = append(durations, hours[i].P95DurationSecs)
		}
	}
	var alerts []JobAlert
	judge := func(metric string, value float64, usual []float64, margin func(average float64) float64) {
		if len(usual) < jobBaselineMinHours {
			return
		}
		average, deviation := spread(usual)
		distance := max(jobDeviations*deviation, margin(average))
		if value <= average+distance {
			return
		}
		alerts = append(alerts, JobAlert{
			ProjectID: window.ProjectID,
			Excess:    (value - average) / distance,
			JobID:     window.JobID, Metric: metric, Value: value, Average: average, Limit: average + distance,
			Runs: window.Runs, EndpointHealth: window.EndpointHealth,
		})
	}
	judge(JobMetricFailureRate, failureRate(window), failureRates, func(float64) float64 { return minFailureRateMargin })
	judge(JobMetricP95DurationSecs, window.P95DurationSecs, durations, func(average float64) float64 {
		return max(average*minDurationMarginRatio, minDurationMarginSecs)
	})
	return alerts
}

func failureRate(w store.JobRunWindow) float64 {
	if w.Runs == 0 {
		return 0
	}
	return float64(w.Failed) / float64(w.Runs)
}

// spread is the average and the standard deviation of at least one value.
func spread(values []float64) (average, deviation float64) {
	count := float64(len(values))
	for _, v := range values {
		average += v / count
	}
	var variance float64
	for _, v := range values {
		variance += (v - average) * (v - average) / count
	}
	return average, math.Sqrt(variance)
}
