//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// noFireLimits is a project without limits, for batch stores that test something else.
type noFireLimits struct{}

func (noFireLimits) GetProjectQuota(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
	return nil, nil
}

func (noFireLimits) CountProjectQueuedRuns(context.Context, string) (int, error) { return 0, nil }

func (noFireLimits) CountProjectActiveRuns(context.Context, string) (int, error) { return 0, nil }

func (noFireLimits) CountRunsForJobSince(context.Context, string, time.Duration) (int, error) {
	return 0, nil
}

func (noFireLimits) SumProjectDailyCostMicrousd(context.Context, string, string) (int64, error) {
	return 0, nil
}

type mockBatchStore struct {
	noFireLimits

	flushable         []store.FlushableBatch
	drainedItems      []domain.BatchBufferItem
	deletedItems      []string
	jobs              map[string]*domain.Job
	getJobCalls       atomic.Int32
	tryAdvisoryLockFn func(ctx context.Context, lockID int64) (bool, error)
	withTxCalled      bool
	drainTxCalled     bool
	committed         bool
	rolledBack        bool
	// drained are the items of the open transaction, deleted only if it commits.
	drained []string
}

func (m *mockBatchStore) ListFlushableBatches(context.Context, store.HeldBatches) ([]store.FlushableBatch, error) {
	batches := m.flushable
	m.flushable = nil // each batch holds one run's items
	return batches, nil
}

func (m *mockBatchStore) GetJobScoped(_ context.Context, _ store.TenantScope, id string) (*domain.Job, error) {
	m.getJobCalls.Add(1)
	if m.jobs != nil {
		if job, ok := m.jobs[id]; ok {
			return job, nil
		}
	}
	return nil, nil
}

func (m *mockBatchStore) TryAdvisoryLock(ctx context.Context, lockID int64) (bool, error) {
	if m.tryAdvisoryLockFn != nil {
		return m.tryAdvisoryLockFn(ctx, lockID)
	}
	return true, nil
}

func (m *mockBatchStore) ReleaseAdvisoryLock(_ context.Context, _ int64) error {
	return nil
}

func (m *mockBatchStore) WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	m.withTxCalled = true
	m.drained = nil
	if err := fn(ctx, &mockDebounceTx{store: &mockDebounceStore{}}); err != nil {
		m.rolledBack = true
		return err
	}
	m.committed = true
	m.deletedItems = append(m.deletedItems, m.drained...)
	return nil
}

func (m *mockBatchStore) DrainBatchBufferInTx(
	_ context.Context, _ store.DBTX, _, _ string, _ int,
) ([]domain.BatchBufferItem, error) {
	m.drainTxCalled = true
	for i := range m.drainedItems {
		item := m.drainedItems[i]
		m.drained = append(m.drained, item.ID)
	}
	return m.drainedItems, nil
}

func TestBatchFlusher_FlushesReadyBatch(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "", ItemCount: 3, OldestAt: time.Now().Add(-10 * time.Second)},
		},
		drainedItems: []domain.BatchBufferItem{
			{ID: "i1", JobID: "job-1", ProjectID: "proj-1", Payload: json.RawMessage(`{"a":1}`), Priority: 3, CreatedBy: "user-1"},
			{ID: "i2", JobID: "job-1", ProjectID: "proj-1", Payload: json.RawMessage(`{"a":2}`), Priority: 3},
			{ID: "i3", JobID: "job-1", ProjectID: "proj-1", Payload: json.RawMessage(`{"a":3}`), Priority: 3},
		},
		jobs: map[string]*domain.Job{
			"job-1": {
				ID:              "job-1",
				ProjectID:       "proj-1",
				Enabled:         true,
				TimeoutSecs:     300,
				BatchMaxSize:    3,
				BatchWindowSecs: 10,
				Version:         1,
				VersionID:       "v-1",
				Tags:            map[string]string{"env": "prod"},
				ExecutionMode:   domain.ExecutionModeWorker,
				Queue:           "priority",
			},
		},
	}

	var enqueued []*domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued = append(enqueued, run)
			return nil
		},
	}
	flusher := NewBatchFlusher(bs, q, time.Second)
	flusher.poll(context.Background())
	require.Len(t, enqueued,
		1)

	run := enqueued[0]
	require.Equal(t, "job-1",
		run.JobID)
	require.Equal(t, "batch",
		run.TriggeredBy,
	)
	require.Equal(t, 3,
		run.Priority)
	require.Equal(t, "user-1",
		run.CreatedBy,
	)
	require.Equal(t, "prod",
		run.Tags["env"])
	require.Equal(t, domain.
		ExecutionModeWorker,
		run.
			ExecutionMode,
	)
	require.Equal(t, "priority",
		run.QueueName,
	)
	require.Equal(t, "batch:job-1::i1:i3",

		run.IdempotencyKey,
	)
	require.Len(t, bs.deletedItems,
		3)

	var payload map[string]any
	require.NoError(t,
		json.Unmarshal(run.
			Payload,
			&payload))

	items, ok := payload["items"].([]any)
	require.True(t, ok)
	require.Len(t, items,
		3)
}

func TestBatchFlusher_TransactionalFlushDrainsAndEnqueuesInOneCommit(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", ItemCount: 2},
		},
		drainedItems: []domain.BatchBufferItem{
			{ID: "item-1", JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", Payload: json.RawMessage(`{"a":1}`)},
			{ID: "item-2", JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", Payload: json.RawMessage(`{"a":2}`)},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60, BatchMaxSize: 2},
		},
	}
	var enqueued []*domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued = append(enqueued, run)
			return nil
		},
	}

	NewBatchFlusher(bs, q, time.Second).poll(context.Background())
	require.False(t, !bs.
		withTxCalled ||
		!bs.drainTxCalled ||
		!bs.
			committed ||
		bs.rolledBack,
	)
	require.Len(t, enqueued,
		1)
	require.Equal(t, "batch:job-1:key:item-1:item-2",

		enqueued[0].
			IdempotencyKey,
	)
	require.Equal(t, []string{"item-1", "item-2"}, bs.deletedItems, "the commit takes the items it carries")
}

func TestBatchFlusher_TransactionalRunTTLOverridesTimeout(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", ItemCount: 1},
		},
		drainedItems: []domain.BatchBufferItem{
			{ID: "item-1", JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", Payload: json.RawMessage(`{"a":1}`)},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60, RunTTLSecs: 3600, BatchMaxSize: 1},
		},
	}
	var enqueued *domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued = run
			return nil
		},
	}

	before := time.Now()
	NewBatchFlusher(bs, q, time.Second).poll(context.Background())
	after := time.Now()

	require.NotNil(t, enqueued)
	require.NotNil(t, enqueued.ExpiresAt)
	require.True(t, enqueued.ExpiresAt.After(before.Add(55*time.Minute)))
	require.True(t, enqueued.ExpiresAt.Before(after.Add(65*time.Minute)))
}

func TestBatchFlusher_TransactionalEnqueueFailureRollsBackDrain(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", ItemCount: 1},
		},
		drainedItems: []domain.BatchBufferItem{
			{ID: "item-1", JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", Payload: json.RawMessage(`{"a":1}`)},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60, BatchMaxSize: 1},
		},
	}
	q := &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return errors.New("enqueue failed")
		},
	}

	NewBatchFlusher(bs, q, time.Second).poll(context.Background())
	require.False(t, !bs.
		rolledBack || bs.
		committed,
	)
	require.Empty(t, bs.deletedItems)
}

func TestMarshalBatchPayloadPreservesRawItems(t *testing.T) {
	t.Parallel()

	payload, err := marshalBatchPayload([]domain.BatchBufferItem{
		{ID: "item-1", Payload: json.RawMessage(`{"a":1}`)},
		{ID: "item-2", Payload: json.RawMessage(`"quoted"`)},
		{ID: "item-3"},
		{ID: "item-4", Payload: json.RawMessage(`[true,false]`)},
	})
	require.NoError(t, err)
	require.JSONEq(t, `{"items":[{"a":1},"quoted",null,[true,false]]}`, string(payload))
}

func TestMarshalBatchPayloadRejectsInvalidRawItem(t *testing.T) {
	t.Parallel()

	payload, err := marshalBatchPayload([]domain.BatchBufferItem{
		{ID: "bad-item", Payload: json.RawMessage(`{"broken"`)},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "bad-item")
	require.Nil(t, payload)
}

func BenchmarkMarshalBatchPayload(b *testing.B) {
	items := make([]domain.BatchBufferItem, 128)
	for i := range items {
		items[i] = domain.BatchBufferItem{Payload: json.RawMessage(`{"value":123,"status":"queued"}`)}
	}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		payload, err := marshalBatchPayload(items)
		if err != nil {
			b.Fatalf("marshalBatchPayload() error = %v", err)
		}
		if len(payload) == 0 {
			b.Fatal("marshalBatchPayload() returned empty payload")
		}
	}
}

func TestBatchFlusher_TransactionalIdempotencyConflictCommitsDrain(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", ItemCount: 1},
		},
		drainedItems: []domain.BatchBufferItem{
			{ID: "item-1", JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", Payload: json.RawMessage(`{"a":1}`)},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60, BatchMaxSize: 1},
		},
	}
	q := &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return domain.ErrIdempotencyConflict
		},
	}

	NewBatchFlusher(bs, q, time.Second).poll(context.Background())
	require.False(t, !bs.
		committed || bs.
		rolledBack,
	)
}

// A batch is drained only in the transaction that writes its run: there is no
// path that deletes the items apart from it.
func TestBatchFlusher_DUR372_ARefusedEnqueueRollsTheDrainBack(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", ItemCount: 1},
		},
		drainedItems: []domain.BatchBufferItem{
			{ID: "item-1", JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", Payload: json.RawMessage(`{"a":1}`)},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60, BatchMaxSize: 10},
		},
	}
	q := &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return errors.New("enqueue failed")
		},
	}
	flusher := NewBatchFlusher(bs, q, time.Second)
	flusher.poll(context.Background())
	require.True(t, bs.drainTxCalled)
	require.True(t, bs.rolledBack)
	require.Empty(t, bs.deletedItems)
}

func TestBatchFlusher_IdempotencyConflictDeletesPreviouslyFlushedItems(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", ItemCount: 1},
		},
		drainedItems: []domain.BatchBufferItem{
			{ID: "item-1", JobID: "job-1", ProjectID: "proj-1", BatchKey: "key", Payload: json.RawMessage(`{"a":1}`)},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60, BatchMaxSize: 10},
		},
	}
	q := &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return domain.ErrIdempotencyConflict
		},
	}
	flusher := NewBatchFlusher(bs, q, time.Second)
	flusher.poll(context.Background())
	require.False(t, len(bs.deletedItems) != 1 ||
		bs.deletedItems[0] != "item-1",
	)
}

func TestBatchFlusher_SkipsDisabledJob(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "", ItemCount: 2},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: false},
		},
	}

	var enqueued []*domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued = append(enqueued, run)
			return nil
		},
	}
	flusher := NewBatchFlusher(bs, q, time.Second)
	flusher.poll(context.Background())
	require.Empty(t, enqueued)
}

func TestBatchFlusher_SkipsWhenLockNotAcquired(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "", ItemCount: 1},
		},
		tryAdvisoryLockFn: func(context.Context, int64) (bool, error) {
			return false, nil
		},
	}

	var enqueued []*domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued = append(enqueued, run)
			return nil
		},
	}
	flusher := NewBatchFlusher(bs, q, time.Second)
	flusher.poll(context.Background())
	require.Empty(t, enqueued)
}

func TestBatchFlusher_EmptyDrain(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "", ItemCount: 2},
		},
		drainedItems: nil,
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60, BatchMaxSize: 10},
		},
	}

	var enqueued []*domain.JobRun
	q := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued = append(enqueued, run)
			return nil
		},
	}
	flusher := NewBatchFlusher(bs, q, time.Second)
	flusher.poll(context.Background())
	require.Empty(t, enqueued)
}

// A pause between two batches of one pass holds the second one.
func TestBatchFlusher_ReadsTheJobForEachBatch(t *testing.T) {
	t.Parallel()

	bs := &mockBatchStore{
		flushable: []store.FlushableBatch{
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "a", ItemCount: 1},
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "b", ItemCount: 1},
			{JobID: "job-1", ProjectID: "proj-1", BatchKey: "c", ItemCount: 1},
		},
		drainedItems: []domain.BatchBufferItem{
			{ID: "i1", JobID: "job-1", ProjectID: "proj-1", Payload: json.RawMessage(`{"a":1}`), Priority: 1},
		},
		jobs: map[string]*domain.Job{
			"job-1": {ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 30, BatchMaxSize: 1},
		},
	}
	q := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error { return nil }}
	flusher := NewBatchFlusher(bs, q, time.Second)

	flusher.poll(context.Background())
	require.EqualValues(t, 3, bs.getJobCalls.Load())
}
