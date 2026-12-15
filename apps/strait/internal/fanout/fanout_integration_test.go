//go:build integration

package fanout_test

import (
	"context"
	"log"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/fanout"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/leakcheck"
)

var testDB *testutil.TestDB

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	testDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "fanout")
	if err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	code := m.Run()
	testDB.Cleanup(ctx)
	os.Exit(leakcheck.Verify(code))
}

// Every row of a fan-out is queued, both when the writes run side by side on the
// pool and when the request's transaction is on the context, where they cannot.
func TestEVT327_FanOutQueuesEveryRowOnThePoolAndOnARequestTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	queries := store.NewWithContextRouting(testDB.Pool)
	projectID := testutil.ID("proj-fanout")
	deliveries := func() []domain.NotificationDelivery {
		return lo.Times(12, func(i int) domain.NotificationDelivery {
			channel := &domain.NotificationChannel{
				ProjectID: projectID, ChannelType: domain.ChannelTypeSlack,
				Name: "ch-" + uuid.NewString(), Config: []byte(`{}`), Enabled: true,
			}
			require.NoError(t, queries.CreateNotificationChannel(ctx, channel), i)
			return domain.NotificationDelivery{
				ChannelID: channel.ID, ProjectID: projectID,
				EventType: domain.NotificationEventApprovalRequested, Payload: []byte(`{}`),
			}
		})
	}
	queued := func(sent []domain.NotificationDelivery) int {
		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM notification_deliveries WHERE id = ANY($1) AND status = 'pending' AND max_attempts = 3`,
			lo.Map(sent, func(d domain.NotificationDelivery, _ int) string { return d.ID })).Scan(&n))
		return n
	}

	onPool := deliveries()
	for _, err := range fanout.Notifications(ctx, queries, onPool) {
		require.NoError(t, err)
	}
	assert.Equal(t, len(onPool), queued(onPool))

	onTx := deliveries()
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(ctx)) })
	for _, err := range fanout.Notifications(store.ContextWithTx(ctx, tx), queries, onTx) {
		require.NoError(t, err)
	}
	assert.Zero(t, queued(onTx), "rows of an open transaction are not yet visible")
	require.NoError(t, tx.Commit(ctx))
	assert.Equal(t, len(onTx), queued(onTx))
}

// notificationInsertTracer counts round trips and the statements that insert
// notification deliveries.
type notificationInsertTracer struct {
	roundTrips atomic.Int64
	inserts    atomic.Int64
}

func (c *notificationInsertTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	c.roundTrips.Add(1)
	if strings.Contains(data.SQL, "INSERT INTO notification_deliveries") {
		c.inserts.Add(1)
	}
	return ctx
}

func (c *notificationInsertTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (c *notificationInsertTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.roundTrips.Add(1)
	return ctx
}

func (c *notificationInsertTracer) TraceBatchQuery(_ context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	if strings.Contains(data.SQL, "INSERT INTO notification_deliveries") {
		c.inserts.Add(1)
	}
}

func (c *notificationInsertTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func TestEVT327_ALargeFanOutUsesOneInsertStatement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	setup := store.NewWithContextRouting(testDB.Pool)
	projectID := testutil.ID("proj-fanout-batch-" + uuid.NewString())
	channelIDs := make([]string, 100)
	for i := range channelIDs {
		channel := &domain.NotificationChannel{
			ProjectID: projectID, ChannelType: domain.ChannelTypeSlack,
			Name: "ch-" + uuid.NewString(), Config: []byte(`{}`), Enabled: true,
		}
		require.NoError(t, setup.CreateNotificationChannel(ctx, channel), i)
		channelIDs[i] = channel.ID
	}
	deliveries := lo.Map(channelIDs, func(channelID string, _ int) domain.NotificationDelivery {
		return domain.NotificationDelivery{
			ChannelID: channelID, ProjectID: projectID,
			EventType: domain.NotificationEventApprovalRequested, Payload: []byte(`{}`),
		}
	})

	tracer := &notificationInsertTracer{}
	traced, err := testDB.TracedPool(ctx, tracer)
	require.NoError(t, err)
	t.Cleanup(traced.Close)
	queries := store.NewWithContextRouting(traced)

	errs := fanout.Notifications(ctx, queries, deliveries)
	for i, err := range errs {
		require.NoError(t, err, "row %d", i)
	}
	assert.Equal(t, int64(1), tracer.inserts.Load(), "one insert statement carries the whole fan-out")
	assert.LessOrEqual(t, tracer.roundTrips.Load(), int64(len(deliveries)/10), "at least ten times fewer round trips")

	var queued int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM notification_deliveries WHERE id = ANY($1) AND status = 'pending' AND max_attempts = 3`,
		lo.Map(deliveries, func(d domain.NotificationDelivery, _ int) string { return d.ID })).Scan(&queued))
	assert.Equal(t, len(deliveries), queued)
}

func TestEVT327_AFailedBatchFallsBackPerRowAndLosesNoGoodRow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	queries := store.NewWithContextRouting(testDB.Pool)
	projectID := testutil.ID("proj-fanout-fallback-" + uuid.NewString())
	channel := &domain.NotificationChannel{
		ProjectID: projectID, ChannelType: domain.ChannelTypeSlack,
		Name: "ch-" + uuid.NewString(), Config: []byte(`{}`), Enabled: true,
	}
	require.NoError(t, queries.CreateNotificationChannel(ctx, channel))

	deliveries := lo.Times(6, func(i int) domain.NotificationDelivery {
		channelID := channel.ID
		if i == 3 {
			channelID = uuid.NewString()
		}
		return domain.NotificationDelivery{
			ChannelID: channelID, ProjectID: projectID,
			EventType: domain.NotificationEventApprovalRequested, Payload: []byte(`{}`),
		}
	})
	errs := fanout.Notifications(ctx, queries, deliveries)
	require.Len(t, errs, 6)
	for i, err := range errs {
		if i == 3 {
			require.Error(t, err)
		} else {
			require.NoError(t, err, "good row %d", i)
		}
	}

	var queued int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM notification_deliveries WHERE id = ANY($1) AND status = 'pending' AND max_attempts = 3`,
		lo.Map(deliveries, func(d domain.NotificationDelivery, _ int) string { return d.ID })).Scan(&queued))
	assert.Equal(t, 5, queued, "every row but the bad one is written")
}
