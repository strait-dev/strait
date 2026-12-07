package scheduler

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"strait/internal/store"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeRetentionStore holds the runs each project still has past its retention.
type fakeRetentionStore struct {
	projects []store.RetentionProject
	due      map[string]int64
	broken   map[string]bool
	lagging  bool
	cutoffs  map[string]store.RunRetentionCutoffs
	order    []string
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

func (f *fakeRetentionStore) AnalyticsExportLagging(context.Context, store.SystemScope, time.Time) (bool, error) {
	return f.lagging, nil
}

func (f *fakeRetentionStore) SweepExpiredKeys(context.Context, store.SystemScope) (int64, error) {
	return 0, nil
}

func (f *fakeRetentionStore) SweepStaleBuffers(context.Context, store.SystemScope, int) (int64, error) {
	return 0, nil
}

func (f *fakeRetentionStore) SweepReadyEvents(context.Context, store.SystemScope, int) (int64, error) {
	return 0, nil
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

func (f *fakeProjectPurger) PurgeRecordBatch(ctx context.Context, id string) (int64, bool, error) {
	return f.PurgeBatch(ctx, "record "+id, time.Time{})
}

func (f *fakeProjectPurger) Due(context.Context, time.Time) ([]string, error) { return f.due, nil }

func (f *fakeProjectPurger) PurgeBatch(_ context.Context, id string, _ time.Time) (int64, bool, error) {
	if f.broken[id] {
		return 0, false, errors.New("purge failed")
	}
	f.batches[id]--
	return 1, f.batches[id] <= 0, nil
}

func newFakeRetentionStore(projects ...store.RetentionProject) *fakeRetentionStore {
	return &fakeRetentionStore{
		projects: projects,
		due:      map[string]int64{},
		broken:   map[string]bool{},
		cutoffs:  map[string]store.RunRetentionCutoffs{},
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
	assert.Equal(t, []string{"retention_runs", "sweep_keys", "sweep_engine", "sweep_buffers", "purge_project", "purge_connections"}, names)
	assert.Len(t, locks, len(names), "every job has a lock of its own")
	assert.Len(t, r.components(), len(names))
}
