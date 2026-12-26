package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/insights"
	"strait/internal/store"
)

// jobAnomalies is a store whose jobs all usually succeed and now fail. The jobs
// fail the more the later they come.
type jobAnomalies struct {
	jobs    map[string]string
	failing map[string]bool
	told    []string
	readErr error
}

func (s *jobAnomalies) ListBusyJobWindows(
	_ context.Context, _ store.SystemScope, _ time.Time, _ int, after string, _ int,
) ([]store.JobRunWindow, error) {
	if after != "" {
		return nil, s.readErr
	}
	var windows []store.JobRunWindow
	for i := range len(s.jobs) {
		id := fmt.Sprintf("job-%02d", i)
		windows = append(windows, store.JobRunWindow{JobID: id, ProjectID: s.jobs[id], Runs: 100, Failed: int64(50 + i)})
	}
	return windows, s.readErr
}

func (s *jobAnomalies) ListJobHours(
	_ context.Context, _ store.SystemScope, jobIDs []string, _, _ time.Time,
) ([]store.JobRunWindow, error) {
	return lo.FlatMap(jobIDs, func(id string, _ int) []store.JobRunWindow {
		return lo.Times(24, func(int) store.JobRunWindow { return store.JobRunWindow{JobID: id, Runs: 100} })
	}), nil
}

func (s *jobAnomalies) RecordJobAnomaly(_ context.Context, scope store.ProjectScope, anomaly store.JobAnomaly) (bool, error) {
	if s.failing[anomaly.JobID] {
		return false, errors.New("refused")
	}
	if scope.ProjectID() != s.jobs[anomaly.JobID] {
		return false, nil
	}
	s.told = append(s.told, anomaly.JobID+" "+anomaly.Metric)
	return true, nil
}

func TestINS085_AnomalyMonitorTellsOfJobs(t *testing.T) {
	t.Parallel()
	monitor := func(costs *mockAnomalyMonitorStore, jobs JobAnomalyStore) *AnomalyMonitor {
		am := NewAnomalyMonitor(costs, time.Minute).WithJobAlerts(jobs)
		am.logger = slog.New(slog.DiscardHandler)
		return am
	}
	failureRate := " " + insights.JobMetricFailureRate

	t.Run("INS-085 an alert is told once in its cooldown, also when the cost part fails", func(t *testing.T) {
		t.Parallel()
		jobs := &jobAnomalies{jobs: map[string]string{"job-00": "proj-1", "job-01": "proj-2"}}
		am := monitor(&mockAnomalyMonitorStore{
			listOrgIDsWithCostFn: func(context.Context) ([]string, error) { return nil, errors.New("costs refused") },
		}, jobs)
		require.NoError(t, am.checkLocked(context.Background()))
		require.NoError(t, am.checkLocked(context.Background()))
		assert.Equal(t, []string{"job-01" + failureRate, "job-00" + failureRate}, jobs.told)
	})

	t.Run("INS-085 an alert that cannot be written has no cooldown and stops no other", func(t *testing.T) {
		t.Parallel()
		jobs := &jobAnomalies{jobs: map[string]string{"job-00": "proj-1", "job-01": "proj-1"}, failing: map[string]bool{"job-01": true}}
		am := monitor(&mockAnomalyMonitorStore{}, jobs)
		require.NoError(t, am.checkLocked(context.Background()))
		assert.Equal(t, []string{"job-00" + failureRate}, jobs.told)
		jobs.failing = nil
		require.NoError(t, am.checkLocked(context.Background()))
		assert.Equal(t, []string{"job-00" + failureRate, "job-01" + failureRate}, jobs.told)
	})

	t.Run("INS-085 a pass tells a project of its ten worst jobs, and the next pass of the rest", func(t *testing.T) {
		t.Parallel()
		jobs := &jobAnomalies{jobs: map[string]string{"job-00": "proj-2"}}
		for i := 1; i <= 12; i++ {
			jobs.jobs[fmt.Sprintf("job-%02d", i)] = "proj-1"
		}
		am := monitor(&mockAnomalyMonitorStore{}, jobs)
		require.NoError(t, am.checkLocked(context.Background()))
		require.Len(t, jobs.told, 11)
		assert.Equal(t, "job-12"+failureRate, jobs.told[0])
		assert.Equal(t, "job-00"+failureRate, jobs.told[10], "one project does not use up another's alerts")
		require.NoError(t, am.checkLocked(context.Background()))
		assert.Equal(t, []string{"job-02" + failureRate, "job-01" + failureRate}, jobs.told[11:])
	})

	t.Run("INS-085 a cooldown that cannot be read tells nothing", func(t *testing.T) {
		t.Parallel()
		jobs := &jobAnomalies{jobs: map[string]string{"job-00": "proj-1"}}
		cooldown := NewRedisCooldown(brokenCooldownClient{}, 0)
		require.NoError(t, monitor(&mockAnomalyMonitorStore{}, jobs).WithCooldown(cooldown).checkLocked(context.Background()))
		assert.Empty(t, jobs.told)
	})

	t.Run("INS-085 a failed read fails the pass", func(t *testing.T) {
		t.Parallel()
		refused := errors.New("refused")
		require.ErrorIs(t, monitor(&mockAnomalyMonitorStore{}, &jobAnomalies{readErr: refused}).checkLocked(context.Background()), refused)
	})
}

type brokenCooldownClient struct{}

func (brokenCooldownClient) Get(context.Context, string) (string, error) {
	return "", errors.New("redis is down")
}

func (brokenCooldownClient) Set(context.Context, string, any, time.Duration) error { return nil }
