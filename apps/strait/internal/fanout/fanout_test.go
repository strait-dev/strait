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
