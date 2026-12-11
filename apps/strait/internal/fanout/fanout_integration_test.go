//go:build integration

package fanout_test

import (
	"context"
	"log"
	"os"
	"testing"

	"github.com/google/uuid"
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
