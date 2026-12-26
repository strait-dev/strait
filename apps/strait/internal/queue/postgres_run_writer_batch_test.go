package queue

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// mockBatchDB implements store.DBTX for unit testing EnqueueBatch. It answers the statement that
// creates runs with a row for each of them.
type mockBatchDB struct {
	mu         sync.Mutex
	execFn     func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	queryRowFn func(ctx context.Context, sql string, args ...any) pgx.Row
	execCalls  []execCall
	inserts    []execCall
	// insertErr fails the insert, and refuse answers it with no row.
	insertErr error
	refuse    bool
}

type execCall struct {
	sql  string
	args []any
}

// insertedRunRows answers the statement that creates many runs from the arguments it was sent, with
// the state the database would give each run.
type insertedRunRows struct {
	pgx.Rows

	args []any
	next int
	err  error
}

func (r *insertedRunRows) Next() bool {
	if r.err != nil || r.next >= len(r.ids()) {
		return false
	}
	r.next++
	return true
}

func (r *insertedRunRows) Scan(dest ...any) error {
	i := r.next - 1
	states, _ := r.args[runStateArg].([]string)
	follows, _ := r.args[runFollowsScheduleArg].([]bool)
	scheduled, _ := r.args[runScheduledAtArg].([]*time.Time)
	if err := errors.Join(assignStringDest(dest[0], r.ids()[i]), assignTimeDest(dest[1], time.Now())); err != nil {
		return err
	}
	return assignRunStatusDest(dest[8], insertedState(states[i], follows[i], scheduled[i]))
}

func (r *insertedRunRows) Err() error { return r.err }
func (r *insertedRunRows) Close()     {}

func (r *insertedRunRows) ids() []string {
	ids, ok := r.args[runIDArg].([]string)
	if !ok {
		return nil
	}
	return ids
}

// answerRunInsert is a query function that creates every run, or fails with err.
func answerRunInsert(err error) func(context.Context, string, ...any) (pgx.Rows, error) {
	return func(_ context.Context, _ string, args ...any) (pgx.Rows, error) {
		return &insertedRunRows{args: args, err: err}, nil
	}
}

// Positions among the arguments of a run insert.
const (
	runIDArg              = 0
	runStateArg           = 4
	runFollowsScheduleArg = 5
	runPriorityArg        = 10
	runExecutionModeArg   = 12
	runMetadataArg        = 16
	runTagsArg            = 17
	runScheduledAtArg     = 30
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

func (m *mockBatchDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inserts = append(m.inserts, execCall{sql: sql, args: args})
	if m.refuse {
		return &insertedRunRows{args: []any{[]string{}}}, nil
	}
	return &insertedRunRows{args: args, err: m.insertErr}, nil
}

func (m *mockBatchDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if m.queryRowFn != nil {
		return m.queryRowFn(ctx, sql, args...)
	}
	return nil
}

// insertedDocuments returns one document column of the only insert sent, with a document per run.
func (m *mockBatchDB) insertedDocuments(t *testing.T, column int) [][]byte {
	t.Helper()
	require.Len(t, m.inserts, 1, "one statement creates every run")
	documents, ok := m.inserts[0].args[column].([][]byte)
	require.True(t, ok)
	return documents
}

func (m *mockBatchDB) getExecCalls() []execCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]execCall, len(m.execCalls))
	copy(out, m.execCalls)
	return out
}

var _ store.DBTX = (*mockBatchDB)(nil)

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

	n, err := NewPostgresRunWriter(&mockBatchDB{insertErr: wantErr}).EnqueueBatch(context.Background(), run())
	require.ErrorIs(t, err, wantErr)
	require.Zero(t, n)

	jobLookup := func(found bool) pgx.Row {
		return &mockRow{scanFn: func(dest ...any) error {
			return errors.Join(assignBoolDest(dest[0], found), assignBoolDest(dest[1], found))
		}}
	}
	noJob := func(context.Context, string, ...any) pgx.Row { return jobLookup(false) }
	n, err = NewPostgresRunWriter(&mockBatchDB{refuse: true, queryRowFn: noJob}).EnqueueBatch(context.Background(), run())
	var terminal *TerminalEnqueueError
	require.ErrorAs(t, err, &terminal)
	require.Equal(t, "job_not_found", terminal.Reason)
	require.Zero(t, n)

	keyed := run()
	keyed[0].ID = "run-keyed"
	keyed[0].IdempotencyKey = "key-1"
	claimsKey := func(_ context.Context, sql string, _ ...any) pgx.Row {
		if strings.Contains(sql, "trigger_keys") {
			return keyClaimRow("run-keyed", nil)
		}
		return jobLookup(true)
	}
	_, err = NewPostgresRunWriter(&mockBatchDB{refuse: true, queryRowFn: claimsKey}).
		EnqueueBatch(context.Background(), keyed)
	require.ErrorIs(t, err, domain.ErrIdempotencyConflict)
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

	tags := db.insertedDocuments(t, runTagsArg)
	require.Len(t, tags, 1)
	require.JSONEq(t, `{"env":"prod","region":"us-east-1"}`, string(tags[0]))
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

	tags := db.insertedDocuments(t, runTagsArg)
	require.Len(t, tags, 2)
	for _, encoded := range tags {
		require.Equal(t, "{}", string(encoded))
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
