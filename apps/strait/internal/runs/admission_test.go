package runs

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	assert.Contains(t, joined, "SET LOCAL lock_timeout")
	lock := strings.Index(joined, "pg_advisory_xact_lock")
	settings := strings.Index(joined, "FROM project_settings")
	jobs := strings.Index(joined, "FROM jobs")
	require.NotEqual(t, -1, lock)
	assert.Less(t, lock, settings)
	assert.Less(t, settings, jobs)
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
	assert.Equal(t, 3, strings.Count(strings.Join(tx.queryRowSQL, "\n"), "FROM runs"))

	for name, want := range map[string]error{"queued": ErrQueuedQuota, "active": ErrExecutingQuota, "job": ErrJobRateLimit} {
		full := &admissionTx{counts: map[string]int{name: 100}}
		err := Admission{}.checkCounts(context.Background(), full, job, quota)
		require.ErrorIs(t, err, want, name)
		assert.ErrorIs(t, err, ErrLimitReached, name)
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
	return pgconn.CommandTag{}, nil
}

func (tx *admissionTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("admissionTx does not support Query")
}

func (tx *admissionTx) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	tx.queryRowSQL = append(tx.queryRowSQL, sql)
	normalized := strings.Join(strings.Fields(sql), " ")
	switch {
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

type admissionRow struct{ value any }

func (r admissionRow) Scan(dest ...any) error {
	switch d := dest[0].(type) {
	case *int:
		v, ok := r.value.(int)
		if !ok {
			return errors.New("admissionRow value is not int")
		}
		*d = v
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
