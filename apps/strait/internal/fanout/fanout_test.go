package fanout

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/leonardomso/tick"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// slowStore takes a second for each row and counts how many are written at once.
type slowStore struct {
	mu       sync.Mutex
	inFlight int
	peak     int
	written  []string
	failFor  string
}

func (s *slowStore) CreateNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) error {
	s.mu.Lock()
	s.inFlight++
	s.peak = max(s.peak, s.inFlight)
	s.mu.Unlock()

	time.Sleep(time.Second)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.inFlight--
	s.written = append(s.written, d.ChannelID)
	if d.ChannelID == s.failFor {
		return errors.New("insert refused")
	}
	return nil
}

func channels(n int) []domain.NotificationDelivery {
	return lo.Times(n, func(i int) domain.NotificationDelivery {
		return domain.NotificationDelivery{ChannelID: strconv.Itoa(i)}
	})
}

// batchStore writes a whole call in one batch when CreateNotificationDeliveries
// succeeds, and records each single-row write the fallback makes.
type batchStore struct {
	mu          sync.Mutex
	inFlight    int
	peak        int
	batches     [][]string
	batchInputs [][]domain.NotificationDelivery
	single      []string
	batchErr    error
	panicBatch  bool
	failFor     string
	rowDelay    time.Duration
}

func (s *batchStore) CreateNotificationDeliveries(_ context.Context, deliveries []*domain.NotificationDelivery) error {
	s.mu.Lock()
	s.inFlight++
	s.peak = max(s.peak, s.inFlight)
	s.mu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	s.inFlight--
	channels := make([]string, len(deliveries))
	inputs := make([]domain.NotificationDelivery, len(deliveries))
	for i, d := range deliveries {
		channels[i] = d.ChannelID
		inputs[i] = *d
	}
	s.batches = append(s.batches, channels)
	s.batchInputs = append(s.batchInputs, inputs)
	if s.panicBatch {
		panic("batch bug")
	}
	if s.batchErr != nil {
		return s.batchErr
	}
	for _, d := range deliveries {
		if d.ID == "" {
			d.ID = "batch-" + d.ChannelID
		}
	}
	return nil
}

func (s *batchStore) CreateNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) error {
	s.mu.Lock()
	s.inFlight++
	s.peak = max(s.peak, s.inFlight)
	s.mu.Unlock()

	if s.rowDelay > 0 {
		time.Sleep(s.rowDelay)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.inFlight--
	s.single = append(s.single, d.ChannelID)
	if d.ID == "" {
		d.ID = "single-" + d.ChannelID
	}
	if d.ChannelID == s.failFor {
		return errors.New("insert refused")
	}
	return nil
}

func TestNotificationsWritesManyRowsInOneBatch(t *testing.T) {
	t.Parallel()

	rows := &batchStore{}
	retryAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	deliveries := channels(100)
	deliveries[7].ID = "given-id"
	deliveries[7].ProjectID = "project-7"
	deliveries[7].EventType = "approval.requested"
	deliveries[7].Payload = []byte(`{"approval":"a"}`)
	deliveries[7].NextRetryAt = &retryAt
	deliveries[7].DedupeKey = "dedupe-7"

	errs := Notifications(context.Background(), rows, deliveries)

	require.Len(t, errs, 100)
	for i, err := range errs {
		require.NoError(t, err, "row %d", i)
	}
	require.Len(t, rows.batches, 1)
	assert.Len(t, rows.batches[0], 100)
	assert.Equal(t, lo.Times(100, strconv.Itoa), rows.batches[0])
	assert.Empty(t, rows.single)
	input := rows.batchInputs[0][7]
	assert.Equal(t, "given-id", input.ID)
	assert.Equal(t, "project-7", input.ProjectID)
	assert.Equal(t, "approval.requested", input.EventType)
	assert.JSONEq(t, `{"approval":"a"}`, string(input.Payload))
	assert.Equal(t, &retryAt, input.NextRetryAt)
	assert.Equal(t, "dedupe-7", input.DedupeKey)
	for i := range deliveries {
		assert.Equal(t, notificationPending, deliveries[i].Status)
		assert.Equal(t, maxAttempts, deliveries[i].MaxAttempts)
		assert.NotEmpty(t, deliveries[i].ID)
	}
	assert.Equal(t, "given-id", deliveries[7].ID)
}

func TestNotificationsBatchSingleRowAndEmpty(t *testing.T) {
	t.Parallel()

	rows := &batchStore{}
	assert.Empty(t, Notifications(context.Background(), rows, nil))
	assert.Empty(t, rows.batches)
	assert.Empty(t, rows.single)

	deliveries := channels(1)
	errs := Notifications(context.Background(), rows, deliveries)
	require.Len(t, errs, 1)
	require.NoError(t, errs[0])
	require.Len(t, rows.batches, 1)
	assert.Equal(t, []string{"0"}, rows.batches[0])
	assert.Empty(t, rows.single)
	assert.Equal(t, notificationPending, deliveries[0].Status)
	assert.Equal(t, maxAttempts, deliveries[0].MaxAttempts)
	assert.Equal(t, "batch-0", deliveries[0].ID)
}

func TestNotificationsBatchFailureFallsBackPerRow(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		rows := &batchStore{batchErr: errors.New("batch refused"), failFor: "5", rowDelay: time.Second}
		deliveries := channels(10)
		start := time.Now()

		errs := Notifications(context.Background(), rows, deliveries)

		assert.Equal(t, maxInFlight, rows.peak)
		assert.Equal(t, 3*time.Second, time.Since(start))
		require.Len(t, rows.batches, 1)
		assert.ElementsMatch(t, lo.Times(10, strconv.Itoa), rows.single)
		require.Len(t, errs, 10)
		failed := lo.FilterMap(errs, func(err error, i int) (int, bool) { return i, err != nil })
		assert.Equal(t, []int{5}, failed)
		require.EqualError(t, errs[5], "insert refused")
		for i := range deliveries {
			assert.Equal(t, notificationPending, deliveries[i].Status)
			assert.Equal(t, maxAttempts, deliveries[i].MaxAttempts)
			assert.Equal(t, "single-"+strconv.Itoa(i), deliveries[i].ID)
		}
	})
}

func TestNotificationsBatchPanicFallsBackAndTriesEveryRow(t *testing.T) {
	t.Parallel()

	rows := &batchStore{panicBatch: true}
	defer func() {
		panicked, ok := recover().(*tick.PanicError)
		require.True(t, ok, "the batch panic reaches the caller")
		assert.Equal(t, "batch bug", panicked.Value)
		assert.ElementsMatch(t, lo.Times(10, strconv.Itoa), rows.single)
	}()
	Notifications(t.Context(), rows, channels(10))
	t.Fatal("the panic was swallowed")
}

func TestNotificationsBatchOnTransaction(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx := store.ContextWithTx(context.Background(), heldTx{})

		okRows := &batchStore{}
		deliveries := channels(10)
		for _, err := range Notifications(ctx, okRows, deliveries) {
			require.NoError(t, err)
		}
		require.Len(t, okRows.batches, 1)
		assert.Len(t, okRows.batches[0], 10)
		assert.Empty(t, okRows.single)

		fallback := &batchStore{batchErr: errors.New("batch refused"), rowDelay: time.Second}
		start := time.Now()
		for _, err := range Notifications(ctx, fallback, channels(10)) {
			require.NoError(t, err)
		}
		assert.Equal(t, 1, fallback.peak)
		assert.Equal(t, 10*time.Second, time.Since(start))
		require.Len(t, fallback.batches, 1)
		assert.Equal(t, []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9"}, fallback.single)
	})
}

// heldTx stands for the transaction of a request. Nothing is sent through it.
type heldTx struct{ pgx.Tx }

func TestEVT325_RowsAreWrittenAFewAtATimeAndAllBeforeReturning(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		rows := &slowStore{failFor: "5"}
		deliveries := channels(10)
		start := time.Now()

		errs := Notifications(context.Background(), rows, deliveries)

		assert.Equal(t, maxInFlight, rows.peak)
		assert.Equal(t, 3*time.Second, time.Since(start))
		assert.Len(t, rows.written, 10)
		require.Len(t, errs, 10)
		failed := lo.FilterMap(errs, func(err error, i int) (int, bool) { return i, err != nil })
		assert.Equal(t, []int{5}, failed)
		require.EqualError(t, errs[5], "insert refused")
		for _, d := range deliveries {
			assert.Equal(t, "pending", d.Status)
			assert.Equal(t, 3, d.MaxAttempts)
		}
	})
}

func TestEVT326_RowsOnATransactionAreWrittenOneAtATimeInOrder(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		rows := &slowStore{}
		ctx := store.ContextWithTx(context.Background(), heldTx{})

		Notifications(ctx, rows, channels(10))

		assert.Equal(t, 1, rows.peak)
		assert.Equal(t, []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9"}, rows.written)
	})
}

func TestEVT325_NoReceiverWritesNothing(t *testing.T) {
	t.Parallel()

	rows := &slowStore{}
	assert.Empty(t, Notifications(context.Background(), rows, nil))
	assert.Empty(t, rows.written)
}

// refusingStore refuses a row whose context has ended, as the database does, and panics on one row.
type refusingStore struct {
	mu      sync.Mutex
	tried   []string
	cancel  context.CancelFunc
	panicOn string
}

func (s *refusingStore) CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tried = append(s.tried, d.ChannelID)
	if s.cancel != nil {
		s.cancel()
	}
	if d.ChannelID == s.panicOn {
		panic("driver bug")
	}
	return ctx.Err()
}

func TestEVT325_EveryRowIsTriedAlsoAfterACancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	rows := &refusingStore{cancel: cancel}

	errs := Notifications(ctx, rows, channels(10))

	assert.Len(t, rows.tried, 10)
	require.Len(t, errs, 10)
	for i, err := range errs {
		require.ErrorIs(t, err, context.Canceled, "row %d reports why it was not written", i)
	}
}

func TestEVT325_ARowThatPanicsSkipsNoOther(t *testing.T) {
	t.Parallel()
	rows := &refusingStore{panicOn: "2"}

	defer func() {
		panicked, ok := recover().(*tick.PanicError)
		require.True(t, ok, "the panic reaches the caller")
		assert.Equal(t, "driver bug", panicked.Value)
		assert.Len(t, rows.tried, 10)
	}()
	Notifications(t.Context(), rows, channels(10))
	t.Fatal("the panic was swallowed")
}
