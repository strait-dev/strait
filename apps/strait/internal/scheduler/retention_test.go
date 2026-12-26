package scheduler

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// fakeRetentionStore holds the runs each project still has past its retention.
type fakeRetentionStore struct {
	projects        []store.RetentionProject
	due             map[string]int64
	broken          map[string]bool
	lagging         bool
	cutoffs         map[string]store.RunRetentionCutoffs
	duePipelines    map[string]int64
	pipelineCutoffs map[string]time.Time
	order           []string
	dueDeployments  map[string]int64

	lagErr           error
	lagBefore        time.Time
	dueEvents        int64
	eventsAsOf       []time.Time
	dueWebhooks      int64
	dueNotifications int64
	dueRunStats      int64
	webhookErr       error
	deliveriesBefore []time.Time

	deletes     []domain.ProjectDelete
	announced   map[string]bool
	announceErr map[string]error

	dbNow time.Time
	dbErr error
}

func (f *fakeRetentionStore) ListRetentionProjects(context.Context, store.SystemScope) ([]store.RetentionProject, error) {
	return append([]store.RetentionProject(nil), f.projects...), nil
}

func (f *fakeRetentionStore) DeleteRetainedRuns(_ context.Context, scope store.ProjectScope, cutoffs store.RunRetentionCutoffs, limit int) (int64, error) {
	id := scope.ProjectID()
	f.order = append(f.order, id)
	f.cutoffs[id] = cutoffs
	if f.broken[id] {
		return 0, errors.New("delete failed")
	}
	n := min(f.due[id], int64(limit))
	f.due[id] -= n
	return n, nil
}

func (f *fakeRetentionStore) DeleteRetainedPipelineRuns(_ context.Context, scope store.ProjectScope, finishedBefore time.Time, limit int) (int64, error) {
	id := scope.ProjectID()
	f.pipelineCutoffs[id] = finishedBefore
	n := min(f.duePipelines[id], int64(limit))
	f.duePipelines[id] -= n
	return n, nil
}

func (f *fakeRetentionStore) ListDeploymentRetentionProjects(context.Context, store.SystemScope) ([]string, error) {
	return slices.Sorted(maps.Keys(f.dueDeployments)), nil
}

func (f *fakeRetentionStore) DeleteRetainedDeployments(_ context.Context, scope store.ProjectScope, limit int) (int64, error) {
	id := scope.ProjectID()
	if f.broken[id] {
		return 0, errors.New("delete failed")
	}
	n := min(f.dueDeployments[id], int64(limit))
	f.dueDeployments[id] -= n
	return n, nil
}

func (f *fakeRetentionStore) AnalyticsExportLagging(_ context.Context, _ store.SystemScope, before time.Time) (bool, error) {
	f.lagBefore = before
	return f.lagging, f.lagErr
}

func (f *fakeRetentionStore) SweepExpiredKeys(context.Context, store.SystemScope) (int64, error) {
	return 0, nil
}

func (f *fakeRetentionStore) SweepStaleBuffers(context.Context, store.SystemScope, int) (int64, error) {
	return 0, nil
}

func (f *fakeRetentionStore) SweepRetainedEvents(_ context.Context, _ store.SystemScope, asOf time.Time, limit int) (int64, error) {
	f.eventsAsOf = append(f.eventsAsOf, asOf)
	n := min(f.dueEvents, int64(limit))
	f.dueEvents -= n
	return n, nil
}

func (f *fakeRetentionStore) SweepWebhookDeliveries(_ context.Context, _ store.SystemScope, before time.Time, limit int) (int64, error) {
	f.deliveriesBefore = append(f.deliveriesBefore, before)
	if f.webhookErr != nil {
		return 0, f.webhookErr
	}
	n := min(f.dueWebhooks, int64(limit))
	f.dueWebhooks -= n
	return n, nil
}

func (f *fakeRetentionStore) SweepNotificationDeliveries(_ context.Context, _ store.SystemScope, before time.Time, limit int) (int64, error) {
	f.deliveriesBefore = append(f.deliveriesBefore, before)
	n := min(f.dueNotifications, int64(limit))
	f.dueNotifications -= n
	return n, nil
}

func (f *fakeRetentionStore) SweepReadyEvents(context.Context, store.SystemScope, int) (int64, error) {
	return 0, nil
}

func (f *fakeRetentionStore) SweepParkedRuns(context.Context, store.SystemScope, int) (int64, error) {
	return 0, nil
}

func (f *fakeRetentionStore) SweepDeadLetterEvents(context.Context, store.SystemScope, int) (int64, error) {
	return 0, nil
}

func (f *fakeRetentionStore) SweepIdleHealthScores(context.Context, store.SystemScope, int) (int64, error) {
	return 0, nil
}

func (f *fakeRetentionStore) SweepJobRunStats(_ context.Context, _ store.SystemScope, limit int) (int64, error) {
	n := min(f.dueRunStats, int64(limit))
	f.dueRunStats -= n
	return n, nil
}

func (f *fakeRetentionStore) ListUnannouncedProjectDeletes(context.Context, store.SystemScope, int) ([]domain.ProjectDelete, error) {
	return append([]domain.ProjectDelete(nil), f.deletes...), nil
}

// AnnounceProjectDelete reports false for a delete announced here before.
func (f *fakeRetentionStore) AnnounceProjectDelete(_ context.Context, _ store.SystemScope, deleted domain.ProjectDelete) (bool, error) {
	if err := f.announceErr[deleted.ProjectID]; err != nil {
		return false, err
	}
	if f.announced[deleted.ProjectID] {
		return false, nil
	}
	f.announced[deleted.ProjectID] = true
	return true, nil
}

type fakeDeleteNotifier struct {
	sent []string
	err  error
}

func (f *fakeDeleteNotifier) ProjectDeleteRequested(_ context.Context, deleted domain.ProjectDelete) error {
	f.sent = append(f.sent, deleted.ProjectID)
	return f.err
}

type fakeProjectPurger struct {
	due         []string
	records     []string
	batches     map[string]int
	broken      map[string]bool
	keepRecords bool
}

func (f *fakeProjectPurger) PurgesRecords() bool { return !f.keepRecords }

func (f *fakeProjectPurger) DueRecords(context.Context) ([]string, error) { return f.records, nil }

func (f *fakeProjectPurger) PurgeRecordBatch(ctx context.Context, id string) (purged int64, done bool, err error) {
	return f.PurgeBatch(ctx, "record "+id, time.Time{})
}

func (f *fakeProjectPurger) Due(context.Context, time.Time) ([]string, error) { return f.due, nil }

func (f *fakeProjectPurger) PurgeBatch(_ context.Context, id string, _ time.Time) (purged int64, done bool, err error) {
	if f.broken[id] {
		return 0, false, errors.New("purge failed")
	}
	f.batches[id]--
	return 1, f.batches[id] <= 0, nil
}

func newFakeRetentionStore(projects ...store.RetentionProject) *fakeRetentionStore {
	return &fakeRetentionStore{
		projects:     projects,
		due:          map[string]int64{},
		broken:       map[string]bool{},
		cutoffs:      map[string]store.RunRetentionCutoffs{},
		duePipelines: map[string]int64{}, pipelineCutoffs: map[string]time.Time{},

		announced:   map[string]bool{},
		announceErr: map[string]error{},
	}
}

func quietRetention(cfg RetentionConfig) *Retention {
	cfg.Logger = slog.New(slog.DiscardHandler)
	return NewRetention(cfg)
}

func TestRetention_DeleteRuns(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	a, b := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()

	t.Run("RUNS-255 takes batches until no project has a run past its retention", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore(
			store.RetentionProject{ProjectID: a, RunsDays: 30, DeadLetterDays: 30},
			store.RetentionProject{ProjectID: b, RunsDays: 7, DeadLetterDays: 90},
		)
		s.due[a], s.due[b] = 1200, 10

		deleted, err := quietRetention(RetentionConfig{Store: s}).deleteRuns(context.Background(), now)

		require.NoError(t, err)
		assert.EqualValues(t, 1210, deleted)
		assert.Zero(t, s.due[a]+s.due[b])
		assert.ElementsMatch(t, []string{a, b}, s.order[:2], "each project gets a batch before any gets a second")
		assert.Equal(t, now.AddDate(0, 0, -7), s.cutoffs[b].Finished)
		assert.Equal(t, now.AddDate(0, 0, -90), s.cutoffs[b].DeadLetter)
	})

	t.Run("the deployment's limit caps both windows and never lengthens them", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore(
			store.RetentionProject{ProjectID: a, RunsDays: 90, DeadLetterDays: 365},
			store.RetentionProject{ProjectID: b, RunsDays: 3, DeadLetterDays: 3},
		)
		r := quietRetention(RetentionConfig{Store: s, RunDaysLimit: func(string) (int, bool) { return 14, true }})

		_, err := r.deleteRuns(context.Background(), now)

		require.NoError(t, err)
		assert.Equal(t, store.RunRetentionCutoffs{Finished: now.AddDate(0, 0, -14), DeadLetter: now.AddDate(0, 0, -14)}, s.cutoffs[a])
		assert.Equal(t, store.RunRetentionCutoffs{Finished: now.AddDate(0, 0, -3), DeadLetter: now.AddDate(0, 0, -3)}, s.cutoffs[b])
	})

	t.Run("RUNS-255 pipeline runs follow the project's setting, and the server's value without one", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore(
			store.RetentionProject{ProjectID: a, RunsDays: 7, DeadLetterDays: 90, Own: true},
			store.RetentionProject{ProjectID: b, RunsDays: 30, DeadLetterDays: 30},
		)
		s.duePipelines[a], s.due[b] = 250, 1
		cfg := RetentionConfig{Store: s, PipelineDefault: 48 * 24 * time.Hour}

		deleted, err := quietRetention(cfg).deleteRuns(context.Background(), now)

		require.NoError(t, err)
		assert.EqualValues(t, 251, deleted, "pipeline runs alone keep a project in the rounds")
		assert.Equal(t, map[string]time.Time{a: now.AddDate(0, 0, -7), b: now.Add(-48 * 24 * time.Hour)}, s.pipelineCutoffs)
		assert.Equal(t, now.AddDate(0, 0, -30), s.cutoffs[b].Finished)

		cfg.RunDaysLimit = func(string) (int, bool) { return 14, true }
		_, err = quietRetention(cfg).deleteRuns(context.Background(), now)
		require.NoError(t, err)
		assert.Equal(t, map[string]time.Time{a: now.AddDate(0, 0, -7), b: now.AddDate(0, 0, -14)}, s.pipelineCutoffs,
			"the limit of the deployment caps the server's value too")
	})

	t.Run("DB-027 one project's failure does not stop the others", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore(
			store.RetentionProject{ProjectID: a, RunsDays: 30, DeadLetterDays: 30},
			store.RetentionProject{ProjectID: b, RunsDays: 30, DeadLetterDays: 30},
		)
		s.broken[a], s.due[b] = true, 5

		deleted, err := quietRetention(RetentionConfig{Store: s}).deleteRuns(context.Background(), now)

		require.Error(t, err)
		assert.EqualValues(t, 5, deleted)
	})

	t.Run("nothing is deleted while the analytics export is behind", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore(store.RetentionProject{ProjectID: a, RunsDays: 30, DeadLetterDays: 30})
		s.lagging, s.due[a] = true, 5

		deleted, err := quietRetention(RetentionConfig{Store: s}).deleteRuns(context.Background(), now)

		require.NoError(t, err)
		assert.Zero(t, deleted)
		assert.Empty(t, s.order)
	})
}

func TestRetention_DeleteEvents(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

	t.Run("EVT-069 every batch counts ages from the time the export lag was asked at", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore()
		s.dueEvents = 2*retentionEventsBatch + 1

		deleted, err := quietRetention(RetentionConfig{Store: s}).deleteEvents(context.Background(), now)

		require.NoError(t, err)
		assert.EqualValues(t, 2*retentionEventsBatch+1, deleted)
		assert.Equal(t, now.Add(-6*time.Hour), s.lagBefore)
		assert.Equal(t, []time.Time{now, now, now}, s.eventsAsOf)
	})

	t.Run("EVT-069 RUNS-260 no event is deleted while the export is behind, or when its lag is not known", func(t *testing.T) {
		t.Parallel()
		for _, lagErr := range []error{nil, errors.New("no answer")} {
			s := newFakeRetentionStore()
			s.lagging, s.lagErr, s.dueEvents = lagErr == nil, lagErr, 5

			deleted, err := quietRetention(RetentionConfig{Store: s}).deleteEvents(context.Background(), now)

			require.ErrorIs(t, err, lagErr)
			assert.Zero(t, deleted)
			assert.Empty(t, s.eventsAsOf)
		}
	})

	// specs/retention/RetentionBrokenShortEvents.cfg is the counterexample.
	t.Run("EVT-069 the shortest event retention is longer than the lag the export may have", func(t *testing.T) {
		t.Parallel()
		short := domain.ProjectSettingsPatch{RetentionEventsDays: new(1 + int(retentionExportLag/(24*time.Hour)))}
		require.Error(t, short.Validate(), "a project cannot keep events for only %d days", *short.RetentionEventsDays)
		assert.Greater(t, store.SweepKeyWindow, retentionExportLag, "no run goes before its key window ends")
	})
}

func TestRetention_DeleteDeliveries(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	cutoff := now.Add(-30 * 24 * time.Hour)

	t.Run("EVT-148 takes batches of 2,000 until neither table has an old one", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore()
		s.lagging, s.dueWebhooks, s.dueNotifications = true, 4100, 3

		deleted, err := quietRetention(RetentionConfig{Store: s}).deleteDeliveries(context.Background(), now)

		require.NoError(t, err)
		assert.EqualValues(t, 4103, deleted)
		assert.Equal(t, []time.Time{cutoff, cutoff, cutoff, cutoff}, s.deliveriesBefore)
	})

	t.Run("EVT-148 a failed sweep of webhooks does not stop that of notifications", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore()
		s.webhookErr, s.dueNotifications = errors.New("refused"), 3

		deleted, err := quietRetention(RetentionConfig{Store: s}).deleteDeliveries(context.Background(), now)

		require.ErrorIs(t, err, s.webhookErr)
		assert.EqualValues(t, 3, deleted)
	})
}

func TestRetention_SweepsJobRunStats(t *testing.T) {
	t.Parallel()

	t.Run("INS-052 the engine sweep takes batches until no total is past its retention", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore()
		s.dueRunStats = 2*retentionEngineBatch + 7

		deleted, err := quietRetention(RetentionConfig{Store: s}).sweepEngine(context.Background(), time.Now())

		require.NoError(t, err)
		assert.EqualValues(t, 2*retentionEngineBatch+7, deleted)
		assert.Zero(t, s.dueRunStats)
	})
}

func TestRetention_AnnounceProjectDeletes(t *testing.T) {
	t.Parallel()
	deletedAt := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	run := func(s *fakeRetentionStore, alerts ProjectDeleteNotifier) (string, error) {
		var logs bytes.Buffer
		r := NewRetention(RetentionConfig{Store: s, Alerts: alerts, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		deleted, err := r.announceProjectDeletes(context.Background(), time.Now())
		assert.Zero(t, deleted, "nothing is deleted")
		return logs.String(), err
	}
	newStore := func(ids ...string) *fakeRetentionStore {
		s := newFakeRetentionStore()
		for _, id := range ids {
			s.deletes = append(s.deletes, domain.ProjectDelete{ProjectID: id, OrgID: "org-1", DeletedAt: deletedAt})
		}
		return s
	}

	t.Run("warns and notifies once for each delete", func(t *testing.T) {
		t.Parallel()
		s, alerts := newStore("a"), &fakeDeleteNotifier{}

		logs, err := run(s, alerts)
		require.NoError(t, err)
		again, err := run(s, alerts)
		require.NoError(t, err)

		assert.Contains(t, logs, "level=WARN")
		for _, field := range []string{"project_id=a", "org_id=org-1", "erase_after=2026-07-01T12:00:00.000Z"} {
			assert.Contains(t, logs, field)
		}
		assert.Empty(t, again)
		assert.Equal(t, []string{"a"}, alerts.sent)
	})

	t.Run("warns without an operator channel", func(t *testing.T) {
		t.Parallel()
		logs, err := run(newStore("a"), nil)

		require.NoError(t, err)
		assert.Contains(t, logs, "project delete requested")
		assert.NotContains(t, logs, "level=ERROR")
	})

	t.Run("a failed notification is logged as an error and does not stop the rest", func(t *testing.T) {
		t.Parallel()
		alerts := &fakeDeleteNotifier{err: errors.New("receiver down")}

		logs, err := run(newStore("a", "b"), alerts)

		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b"}, alerts.sent)
		assert.Contains(t, logs, "level=ERROR")
		assert.Contains(t, logs, "receiver down")
	})

	t.Run("a delete whose entry failed is not notified and the rest are", func(t *testing.T) {
		t.Parallel()
		s, alerts := newStore("a", "b"), &fakeDeleteNotifier{}
		s.announceErr["a"] = errors.New("append failed")

		logs, err := run(s, alerts)

		require.ErrorContains(t, err, "append failed")
		assert.Equal(t, []string{"b"}, alerts.sent)
		assert.NotContains(t, logs, "project_id=a ")
	})
}

func TestRetention_PurgeProjects(t *testing.T) {
	t.Parallel()

	purger := &fakeProjectPurger{
		due:     []string{"broken", "large", "small"},
		records: []string{"held", "old"},
		batches: map[string]int{"large": 3, "small": 1, "record old": 2},
		broken:  map[string]bool{"broken": true, "record held": true},
	}
	r := quietRetention(RetentionConfig{Projects: purger})

	deleted, err := r.purgeProjects(context.Background(), time.Now())

	require.Error(t, err)
	assert.EqualValues(t, 6, deleted)
	assert.Equal(t, map[string]int{"large": 0, "small": 0, "record old": 0}, purger.batches)
}

// With no purge role connection the projects are still purged, and the Records
// that wait are logged and left alone.
func TestRetention_PurgeProjectsKeepsRecordsWithoutThePurgeRole(t *testing.T) {
	t.Parallel()

	purger := &fakeProjectPurger{
		due:         []string{"small"},
		records:     []string{"old", "older"},
		batches:     map[string]int{"small": 1, "record old": 2, "record older": 1},
		keepRecords: true,
	}
	var logs bytes.Buffer
	r := NewRetention(RetentionConfig{Projects: purger, Logger: slog.New(slog.NewTextHandler(&logs, nil))})

	deleted, err := r.purgeProjects(context.Background(), time.Now())

	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)
	assert.Equal(t, map[string]int{"small": 0, "record old": 2, "record older": 1}, purger.batches)
	assert.Contains(t, logs.String(), "DATABASE_PURGE_URL is not set")
	assert.Contains(t, logs.String(), "projects_waiting=2")
}

func TestRetention_DeleteDeployments(t *testing.T) {
	t.Parallel()
	a, b := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()

	t.Run("BUN-075 takes batches until no project has one past its retention", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore()
		s.dueDeployments = map[string]int64{a: 2*retentionDeploymentBatch + 1, b: 3}

		deleted, err := quietRetention(RetentionConfig{Store: s}).deleteDeployments(context.Background(), time.Now())

		require.NoError(t, err)
		assert.EqualValues(t, 2*retentionDeploymentBatch+4, deleted)
		assert.Equal(t, map[string]int64{a: 0, b: 0}, s.dueDeployments)
	})

	t.Run("BUN-075 a project that fails does not stop the others", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore()
		s.dueDeployments = map[string]int64{a: 5, b: 3}
		s.broken[a] = true

		deleted, err := quietRetention(RetentionConfig{Store: s}).deleteDeployments(context.Background(), time.Now())

		require.ErrorContains(t, err, "project "+a)
		assert.EqualValues(t, 3, deleted)
		assert.Equal(t, map[string]int64{a: 5, b: 0}, s.dueDeployments)
	})
}

func TestRetention_Components(t *testing.T) {
	t.Parallel()

	r := quietRetention(RetentionConfig{})

	jobs := r.jobs()
	names := make([]string, 0, len(jobs))
	locks := map[int64]bool{}
	for _, job := range jobs {
		names = append(names, job.name)
		locks[job.lockID] = true
	}
	assert.Equal(t, []string{"retention_runs", "retention_events", "retention_deliveries", "sweep_keys", "sweep_engine", "sweep_buffers", "announce_project_deletes", "purge_project", "retention_deployments", "purge_connections"}, names)
	assert.Len(t, locks, len(names), "every job has a lock of its own")
	assert.Len(t, r.Jobs(), len(names))
}

// DatabaseTime answers with dbNow, or with the test process's clock.
func (f *fakeRetentionStore) DatabaseTime(context.Context) (time.Time, error) {
	if f.dbErr != nil {
		return time.Time{}, f.dbErr
	}
	return cmp.Or(f.dbNow, time.Now()), nil
}

func TestRetention_DatabaseClock(t *testing.T) {
	t.Parallel()
	project := uuid.Must(uuid.NewV7()).String()
	runsJob := func(r *Retention) Job { return r.Jobs()[0] }

	t.Run("DUR-091 a window is counted from the database clock, not the process's", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore(store.RetentionProject{ProjectID: project, RunsDays: 30, DeadLetterDays: 90})
		s.dbNow = time.Date(2020, 3, 1, 12, 0, 0, 0, time.UTC)
		r := quietRetention(RetentionConfig{Store: s})

		require.NoError(t, runsJob(r).RunOnce(context.Background()))

		assert.Equal(t, s.dbNow.AddDate(0, 0, -30), s.cutoffs[project].Finished)
		assert.Equal(t, s.dbNow.AddDate(0, 0, -90), s.cutoffs[project].DeadLetter)
	})

	t.Run("DUR-091 a pass that cannot read the database clock deletes nothing", func(t *testing.T) {
		t.Parallel()
		s := newFakeRetentionStore(store.RetentionProject{ProjectID: project, RunsDays: 30, DeadLetterDays: 30})
		s.dbErr = errors.New("connection refused")
		r := quietRetention(RetentionConfig{Store: s})

		err := runsJob(r).RunOnce(context.Background())

		require.ErrorIs(t, err, s.dbErr)
		assert.Empty(t, s.order, "deletes made on a guess of the time")
	})
}

// fakeRecordRetention counts the trims it is asked for.
type fakeRecordRetention struct {
	runs    int
	removed int64
	err     error
}

func (f *fakeRecordRetention) Run(context.Context) (int64, error) {
	f.runs++
	return f.removed, f.err
}

func TestRetention_Records(t *testing.T) {
	t.Parallel()
	recordsJob := func(t *testing.T, r *Retention) Job {
		t.Helper()
		jobs := r.Jobs()
		job := jobs[len(jobs)-1]
		require.Equal(t, "retention_records", job.Name)
		return job
	}

	t.Run("DUR-375 record retention is a job of its own, under its own lock, only with a Record", func(t *testing.T) {
		t.Parallel()
		without := quietRetention(RetentionConfig{}).Jobs()
		with := quietRetention(RetentionConfig{Records: &fakeRecordRetention{}, RecordsInterval: time.Minute})

		job := recordsJob(t, with)
		assert.Len(t, with.Jobs(), len(without)+1)
		assert.Equal(t, retentionRecordsLockID, job.LockID)
		assert.Equal(t, time.Minute, job.Interval)
		assert.False(t, job.AtStart)
	})

	trims := []struct {
		name    string
		records *fakeRecordRetention
		status  string
	}{
		{name: "entries removed", records: &fakeRecordRetention{removed: 3}, status: "ok"},
		{name: "one chain fails", records: &fakeRecordRetention{removed: 1, err: errors.New("trim failed")}, status: "error"},
	}
	for _, trim := range trims {
		t.Run("DUR-375 a record retention pass trims once and counts what it removed: "+trim.name, func(t *testing.T) {
			t.Parallel()
			reader := sdkmetric.NewManualReader()
			meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
			operations, err := meter.Int64Counter("operations")
			require.NoError(t, err)
			deleted, err := meter.Int64Counter("deleted")
			require.NoError(t, err)
			trimmed, err := meter.Int64Counter("trimmed")
			require.NoError(t, err)
			r := quietRetention(RetentionConfig{Records: trim.records, Metrics: &telemetry.Metrics{
				ReaperOperations: operations, ReaperRecordsDeleted: deleted, AuditRetentionDeleted: trimmed,
			}})

			err = recordsJob(t, r).RunOnce(context.Background())

			require.ErrorIs(t, err, trim.records.err)
			assert.Equal(t, 1, trim.records.runs)
			var data metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(context.Background(), &data))
			got := map[string]int64{}
			for _, scope := range data.ScopeMetrics {
				for _, m := range scope.Metrics {
					sum, ok := m.Data.(metricdata.Sum[int64])
					require.True(t, ok)
					for _, point := range sum.DataPoints {
						key := []string{m.Name}
						for _, attr := range point.Attributes.ToSlice() {
							key = append(key, string(attr.Key)+"="+attr.Value.AsString())
						}
						got[strings.Join(key, " ")] = point.Value
					}
				}
			}
			assert.Equal(t, map[string]int64{
				"operations operation=audit_retention status=" + trim.status: 1,
				"deleted type=audit_events":                                  trim.records.removed,
				"trimmed":                                                    trim.records.removed,
			}, got)
		})
	}
}
