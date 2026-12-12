package runs

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func admissionLimitedJob() *domain.Job {
	return &domain.Job{
		ID:                  "job-1",
		ProjectID:           "project-1",
		RateLimitMax:        10,
		RateLimitWindowSecs: int(time.Minute.Seconds()),
	}
}

// The schedule fires take the project's advisory lock alone, so an API trigger
// takes it first and then the rows: one order for both.
func TestTRIG044_AdmissionTakesTheProjectLockBeforeItsRows(t *testing.T) {
	t.Parallel()

	tx := &admissionTx{}
	job := admissionLimitedJob()
	require.NoError(t, lockAdmissionRows(context.Background(), tx, job,
		&store.ProjectQuota{ProjectID: job.ProjectID, MaxQueuedRuns: 100}))

	joined := strings.Join(append(tx.execSQL, tx.queryRowSQL...), "\n")
	lock := strings.Index(joined, "pg_advisory_xact_lock")
	settings := strings.Index(joined, "FROM project_settings")
	jobs := strings.Index(joined, "FROM jobs")
	require.NotEqual(t, -1, lock)
	assert.Less(t, lock, settings)
	assert.Less(t, settings, jobs)
	assert.NotContains(t, joined, "lock_timeout", "the timeouts are set once by SetAdmissionTimeouts")
}

func TestAdmissionSetsBothTimeoutsInOneStatement(t *testing.T) {
	t.Parallel()

	tx := &admissionTx{}
	require.NoError(t, store.SetAdmissionTimeouts(context.Background(), tx))

	require.Len(t, tx.execSQL, 1)
	assert.Contains(t, tx.execSQL[0], "set_config('statement_timeout', '250ms', true)")
	assert.Contains(t, tx.execSQL[0], "set_config('lock_timeout', '2500ms', true)")
}

func TestAdmissionWithoutLimitsDoesNoDatabaseWork(t *testing.T) {
	t.Parallel()

	tx := &admissionTx{}
	require.NoError(t, lockAdmissionRows(context.Background(), tx, &domain.Job{ID: "job-1", ProjectID: "project-1"}, nil))
	assert.Empty(t, tx.execSQL)
	assert.Empty(t, tx.queryRowSQL)
}

func TestAdmissionNeedsTransaction(t *testing.T) {
	t.Parallel()

	job := &domain.Job{ID: "job-1", ProjectID: "project-1"}

	assert.False(t, NeedsTransaction(job, nil))
	assert.False(t, NeedsTransaction(job, &store.ProjectQuota{MaxDailyCostMicrousd: 100}))
	assert.True(t, NeedsTransaction(job, &store.ProjectQuota{MaxQueuedRuns: 100}))
	assert.True(t, NeedsTransaction(admissionLimitedJob(), nil))
}

func TestAdmissionCountsInItsTransaction(t *testing.T) {
	t.Parallel()

	job := admissionLimitedJob()
	quota := &store.ProjectQuota{ProjectID: job.ProjectID, MaxQueuedRuns: 100, MaxExecutingRuns: 100}

	tx := &admissionTx{}
	require.NoError(t, Admission{}.checkCounts(context.Background(), tx, job, quota))
	assert.Equal(t, 2, strings.Count(strings.Join(tx.queryRowSQL, "\n"), "FROM runs"),
		"the project's two counts are one statement, the job's rate limit another")

	for name, want := range map[string]error{"queued": ErrQueuedQuota, "active": ErrExecutingQuota, "job": ErrJobRateLimit} {
		full := &admissionTx{counts: map[string]int{name: 100}}
		err := Admission{}.checkCounts(context.Background(), full, job, quota)
		require.ErrorIs(t, err, want, name)
		assert.ErrorIs(t, err, ErrLimitReached, name)
	}
}

func TestAdmissionCountsOneQuotaWithItsOwnStatement(t *testing.T) {
	t.Parallel()

	job := admissionLimitedJob()
	for name, quota := range map[string]*store.ProjectQuota{
		"queued only":    {ProjectID: job.ProjectID, MaxQueuedRuns: 100},
		"executing only": {ProjectID: job.ProjectID, MaxExecutingRuns: 100},
	} {
		tx := &admissionTx{}
		require.NoError(t, Admission{}.checkCounts(context.Background(), tx, job, quota), name)
		assert.Equal(t, 2, strings.Count(strings.Join(tx.queryRowSQL, "\n"), "FROM runs"), name)
		assert.NotContains(t, strings.Join(tx.queryRowSQL, "\n"), "FILTER", name)
	}
}

func BenchmarkAdmissionRowLocks(b *testing.B) {
	job := admissionLimitedJob()
	quota := &store.ProjectQuota{ProjectID: job.ProjectID, MaxQueuedRuns: 100, MaxExecutingRuns: 50}

	b.ReportAllocs()
	for b.Loop() {
		if err := lockAdmissionRows(context.Background(), &admissionTx{}, job, quota); err != nil {
			b.Fatal(err)
		}
	}
}

type admissionTx struct {
	execSQL     []string
	queryRowSQL []string
	counts      map[string]int
}

func (tx *admissionTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	tx.execSQL = append(tx.execSQL, sql)
	return pgconn.NewCommandTag("SELECT 1"), nil
}

func (tx *admissionTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("admissionTx does not support Query")
}

func (tx *admissionTx) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	tx.queryRowSQL = append(tx.queryRowSQL, sql)
	normalized := strings.Join(strings.Fields(sql), " ")
	switch {
	case strings.Contains(normalized, "COUNT(*) FILTER"):
		return admissionRow{value: tx.counts["queued"], second: tx.counts["active"]}
	case strings.Contains(normalized, "state IN ('queued', 'scheduled')"):
		return admissionRow{value: tx.counts["queued"]}
	case strings.Contains(normalized, "state = 'running'"):
		return admissionRow{value: tx.counts["active"]}
	case strings.Contains(normalized, "created_at >= $2"):
		return admissionRow{value: tx.counts["job"]}
	default:
		return admissionRow{value: "id"}
	}
}

type admissionRow struct {
	value  any
	second int
}

func (r admissionRow) Scan(dest ...any) error {
	switch d := dest[0].(type) {
	case *int:
		v, ok := r.value.(int)
		if !ok {
			return errors.New("admissionRow value is not int")
		}
		*d = v
		if len(dest) == 2 {
			second, ok := dest[1].(*int)
			if !ok {
				return errors.New("admissionRow second destination is not int")
			}
			*second = r.second
		}
	case *string:
		v, ok := r.value.(string)
		if !ok {
			return errors.New("admissionRow value is not string")
		}
		*d = v
	default:
		return errors.New("admissionRow unsupported scan destination")
	}
	return nil
}

// busyAdmissionStore reports more runs of the job than any limit allows.
type busyAdmissionStore struct {
	AdmissionStore

	rateCounts int
}

func (s *busyAdmissionStore) CountRunsForJobSince(context.Context, string, time.Time) (int, error) {
	s.rateCounts++
	return 1_000_000, nil
}

func (s *busyAdmissionStore) CountProjectQueuedRuns(context.Context, string) (int, error) {
	return 0, nil
}

func TestAdmissionRateLimitOff(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		max       int
		window    int
		quota     *store.ProjectQuota
		wantError error
		counts    int
	}{
		{name: "a zero maximum never rejects", max: 0, window: 60},
		{name: "a zero window never rejects", max: 1, window: 0},
		{name: "a zero maximum and window never reject", max: 0, window: 0},
		{name: "a zero maximum under a project quota is not counted", max: 0, window: 60, quota: &store.ProjectQuota{MaxQueuedRuns: 10}},
		{name: "a zero window under a project quota is not counted", max: 1, window: 0, quota: &store.ProjectQuota{MaxQueuedRuns: 10}},
		{name: "a limit that is on rejects the same job", max: 1, window: 60, wantError: ErrJobRateLimit, counts: 1},
	} {
		t.Run("RUNS-201 "+tc.name, func(t *testing.T) {
			t.Parallel()
			counted := &busyAdmissionStore{}
			job := &domain.Job{ID: "job-1", ProjectID: "project-1", RateLimitMax: tc.max, RateLimitWindowSecs: tc.window}
			created := false

			err := Admission{Store: counted}.Guard(context.Background(), job, tc.quota,
				func(context.Context, store.DBTX) error {
					created = true
					return nil
				})

			require.ErrorIs(t, err, tc.wantError)
			assert.Equal(t, tc.wantError == nil, created)
			assert.Equal(t, tc.counts, counted.rateCounts)
		})
	}
}
