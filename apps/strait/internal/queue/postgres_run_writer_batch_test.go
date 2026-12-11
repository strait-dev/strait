//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package queue

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// mockBatchDB implements store.DBTX and pgx batches for unit testing EnqueueBatch.
type mockBatchDB struct {
	mu         sync.Mutex
	execFn     func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	queryRowFn func(ctx context.Context, sql string, args ...any) pgx.Row
	execCalls  []execCall
	batches    []*pgx.Batch
	scanErr    error
	closeErr   error
}

type execCall struct {
	sql  string
	args []any
}

func (m *mockBatchDB) SendBatch(_ context.Context, b *pgx.Batch) pgx.BatchResults {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.batches = append(m.batches, b)
	return &mockInsertResults{batch: b, scanErr: m.scanErr, closeErr: m.closeErr}
}

// insertArgs returns the arguments of the run inserts of the only batch sent.
func (m *mockBatchDB) insertArgs(t *testing.T) [][]any {
	t.Helper()
	require.Len(t, m.batches, 1, "the runs travel in one round trip")
	args := make([][]any, 0, m.batches[0].Len())
	for _, queued := range m.batches[0].QueuedQueries {
		args = append(args, queued.Arguments)
	}
	return args
}

type mockInsertResults struct {
	batch    *pgx.Batch
	read     int
	scanErr  error
	closeErr error
}

func (r *mockInsertResults) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, nil }
func (r *mockInsertResults) Query() (pgx.Rows, error)         { return nil, nil }
func (r *mockInsertResults) QueryRow() pgx.Row {
	var args []any
	if r.batch != nil && r.read < len(r.batch.QueuedQueries) {
		args = r.batch.QueuedQueries[r.read].Arguments
	}
	r.read++
	return &mockRow{scanFn: func(dest ...any) error {
		if r.scanErr != nil {
			return r.scanErr
		}
		if createdAt, ok := dest[0].(*time.Time); ok {
			*createdAt = time.Now()
		}
		assignInsertedState(dest, args)
		return nil
	}}
}
func (r *mockInsertResults) Close() error { return r.closeErr }
func (r *mockInsertResults) Tx() pgx.Tx   { return nil }

// Positions among the arguments of a run insert.
const (
	runPriorityArg      = 10
	runExecutionModeArg = 12
	runMetadataArg      = 16
	runTagsArg          = 17
)

func (m *mockBatchDB) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	m.mu.Lock()
	m.execCalls = append(m.execCalls, execCall{sql: sql, args: args})
	m.mu.Unlock()
	if m.execFn != nil {
		return m.execFn(ctx, sql, args...)
	}
	return pgconn.NewCommandTag("SELECT 1"), nil
}

func (m *mockBatchDB) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
	return nil, nil
}

func (m *mockBatchDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if m.queryRowFn != nil {
		return m.queryRowFn(ctx, sql, args...)
	}
	return nil
}

func (m *mockBatchDB) getExecCalls() []execCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]execCall, len(m.execCalls))
	copy(out, m.execCalls)
	return out
}

var (
	_ store.DBTX  = (*mockBatchDB)(nil)
	_ batchSender = (*mockBatchDB)(nil)
)

// mockNoCopyDB implements store.DBTX without pgx batches.
type mockNoCopyDB struct{}

func (m *mockNoCopyDB) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag(""), nil
}

func (m *mockNoCopyDB) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
	return nil, nil
}
func (m *mockNoCopyDB) QueryRow(_ context.Context, _ string, _ ...any) pgx.Row { return nil }

// Tests.

func TestEnqueueBatch_EmptySlice(t *testing.T) {
	t.Parallel()
	q := NewPostgresRunWriter(&mockBatchDB{})
	n, err := q.EnqueueBatch(context.Background(), nil)
	require.NoError(t, err)
	require.EqualValues(t, 0, n)
}

func TestEnqueueBatch_SingleRun(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := []*domain.JobRun{{JobID: "job-1", ProjectID: "proj-1"}}
	n, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

func TestEnqueueBatch_AssignsIDs(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := []*domain.JobRun{
		{JobID: "job-1", ProjectID: "proj-1"},
		{JobID: "job-1", ProjectID: "proj-1"},
	}
	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)

	for _, run := range runs {
		require.NotEmpty(t, run.
			ID)
	}
	require.NotEqual(t, runs[1].ID, runs[0].ID)
}

func TestEnqueueBatch_PreservesExistingIDs(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := []*domain.JobRun{
		{ID: "preset-id-1", JobID: "job-1", ProjectID: "proj-1"},
	}
	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.Equal(t,
		"preset-id-1",
		runs[0].ID)
}

func TestEnqueueBatch_DefaultAttemptToOne(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := []*domain.JobRun{{JobID: "job-1", ProjectID: "proj-1", Attempt: 0}}
	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.Equal(t, 1, runs[0].Attempt)
}

func TestEnqueueBatch_DefaultTriggeredByManual(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := []*domain.JobRun{{JobID: "job-1", ProjectID: "proj-1"}}
	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.Equal(t,
		domain.TriggerManual,

		runs[0].
			TriggeredBy,
	)
}

func TestEnqueueBatch_FutureScheduledAt_StatusDelayed(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	future := time.Now().Add(time.Hour)
	runs := []*domain.JobRun{{JobID: "job-1", ProjectID: "proj-1", ScheduledAt: &future}}
	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.Equal(t,
		domain.RunStateScheduled,

		runs[0].
			Status)
}

func TestEnqueueBatch_PastScheduledAt_StatusQueued(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	past := time.Now().Add(-time.Hour)
	runs := []*domain.JobRun{{JobID: "job-1", ProjectID: "proj-1", ScheduledAt: &past}}
	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.Equal(t,
		domain.RunStateQueued,

		runs[0].
			Status)
}

func TestEnqueueBatch_InsertAndCommitErrors(t *testing.T) {
	t.Parallel()

	run := func() []*domain.JobRun { return []*domain.JobRun{{JobID: "job-1", ProjectID: "proj-1"}} }
	wantErr := errors.New("connection lost")

	_, err := NewPostgresRunWriter(&mockBatchDB{scanErr: wantErr}).EnqueueBatch(context.Background(), run())
	require.ErrorIs(t, err, wantErr)

	n, err := NewPostgresRunWriter(&mockBatchDB{closeErr: wantErr}).EnqueueBatch(context.Background(), run())
	require.ErrorIs(t, err, wantErr, "a batch that does not commit created nothing")
	require.Zero(t, n)

	_, err = NewPostgresRunWriter(&mockBatchDB{scanErr: pgx.ErrNoRows}).EnqueueBatch(context.Background(), run())
	var terminal *TerminalEnqueueError
	require.ErrorAs(t, err, &terminal)
	require.Equal(t, "job_not_found", terminal.Reason)

	keyed := run()
	keyed[0].ID = "run-keyed"
	keyed[0].IdempotencyKey = "key-1"
	claimsKey := func(context.Context, string, ...any) pgx.Row { return keyClaimRow("run-keyed", nil) }
	_, err = NewPostgresRunWriter(&mockBatchDB{scanErr: pgx.ErrNoRows, queryRowFn: claimsKey}).
		EnqueueBatch(context.Background(), keyed)
	require.ErrorIs(t, err, domain.ErrIdempotencyConflict)
}

func TestEnqueueBatch_NoBatchSupport(t *testing.T) {
	t.Parallel()
	q := NewPostgresRunWriter(&mockNoCopyDB{})

	runs := []*domain.JobRun{{JobID: "job-1", ProjectID: "proj-1"}}
	_, err := q.EnqueueBatch(context.Background(), runs)
	require.EqualError(t, err, "enqueue batch: underlying db does not support batches")
}

func TestEnqueueBatch_DoesNotIssueExplicitNotify(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := []*domain.JobRun{
		{JobID: "job-1", ProjectID: "proj-1"},
		{JobID: "job-1", ProjectID: "proj-1"},
	}
	n, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.EqualValues(t, 2, n)

	calls := db.getExecCalls()
	for _, c := range calls {
		require.NotEqual(t, "SELECT pg_notify($1, $2)",

			c.sql)
	}
}

func TestEnqueueBatch_TagsSerialized(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := []*domain.JobRun{{
		JobID:     "job-1",
		ProjectID: "proj-1",
		Tags:      map[string]string{"env": "prod", "region": "us-east-1"},
	}}
	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)

	args := db.insertArgs(t)
	require.Len(t, args, 1)
	tags, ok := args[0][runTagsArg].([]byte)
	require.True(t, ok)
	require.JSONEq(t, `{"env":"prod","region":"us-east-1"}`, string(tags))
}

// Adversarial batch tests.

func TestEnqueueBatch_LargeBatch_100Runs(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := make([]*domain.JobRun, 100)
	for i := range runs {
		runs[i] = &domain.JobRun{
			JobID:     "job-1",
			ProjectID: "proj-1",
			Tags:      map[string]string{"index": strconv.Itoa(i)},
		}
	}

	n, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.EqualValues(t, 100, n)

	ids := make(map[string]bool)
	for _, run := range runs {
		require.False(t,
			ids[run.
				ID])

		ids[run.ID] = true
	}
}

func TestEnqueueBatch_NilTags_DefaultsToEmptyJSON(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := []*domain.JobRun{
		{JobID: "job-1", ProjectID: "proj-1", Tags: nil},
		{JobID: "job-1", ProjectID: "proj-1", Tags: map[string]string{}},
	}
	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)

	args := db.insertArgs(t)
	require.Len(t, args, 2)
	for _, row := range args {
		tags, ok := row[runTagsArg].([]byte)
		require.True(t, ok)
		require.Equal(t, "{}", string(tags))
	}
}

func TestEnqueueBatch_MixedScheduledAt(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	future := time.Now().Add(time.Hour)
	past := time.Now().Add(-time.Hour)
	runs := []*domain.JobRun{
		{JobID: "job-1", ProjectID: "proj-1", ScheduledAt: &future},
		{JobID: "job-1", ProjectID: "proj-1", ScheduledAt: &past},
		{JobID: "job-1", ProjectID: "proj-1"},
	}

	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.Equal(t,
		domain.RunStateScheduled,

		runs[0].
			Status)
	require.Equal(t,
		domain.RunStateQueued,

		runs[1].
			Status)
	require.Equal(t,
		domain.RunStateQueued,

		runs[2].
			Status)
}

func TestEnqueueBatch_PreservesExistingAttempt(t *testing.T) {
	t.Parallel()
	db := &mockBatchDB{}
	q := NewPostgresRunWriter(db)

	runs := []*domain.JobRun{
		{JobID: "job-1", ProjectID: "proj-1", Attempt: 5},
	}

	_, err := q.EnqueueBatch(context.Background(), runs)
	require.NoError(t, err)
	require.Equal(t, 5, runs[0].Attempt)
}
