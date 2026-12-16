//nolint:nilnil // test stores answer missing rows with nil, nil
package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestCreateNotificationDeliveriesUnit(t *testing.T) {
	t.Parallel()

	t.Run("empty writes nothing", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			t.Fatal("empty batch reached the database")
			return nil, nil
		}}
		require.NoError(t, New(db).CreateNotificationDeliveries(t.Context(), nil))
	})

	t.Run("one statement writes every row and fills timestamps", func(t *testing.T) {
		t.Parallel()
		now := time.Now().UTC()
		retryAt := now.Add(time.Minute)
		queries := 0
		var argsSeen []any
		db := &mockDBTX{queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
			queries++
			assert.Contains(t, sql, "FROM unnest(")
			assert.Contains(t, sql, "ON CONFLICT (dedupe_key)")
			argsSeen = args
			return &mockRows{scanFns: []func(dest ...any) error{
				func(dest ...any) error {
					*mustBe[*string](dest[0]) = mustBe[[]string](args[0])[0]
					*mustBe[*time.Time](dest[1]) = now
					*mustBe[*time.Time](dest[2]) = now.Add(time.Second)
					return nil
				},
				func(dest ...any) error {
					*mustBe[*string](dest[0]) = mustBe[[]string](args[0])[1]
					*mustBe[*time.Time](dest[1]) = now.Add(2 * time.Second)
					*mustBe[*time.Time](dest[2]) = now.Add(3 * time.Second)
					return nil
				},
			}}, nil
		}}
		deliveries := []*domain.NotificationDelivery{
			{
				ChannelID: "channel-1", ProjectID: "project-1", EventType: "approval.requested",
				Payload: []byte(`{"a":1}`), Status: "pending", MaxAttempts: 3, NextRetryAt: &retryAt,
				DedupeKey: "dedupe-1",
			},
			{
				ID: "given-id", ChannelID: "channel-2", ProjectID: "project-1", EventType: "approval.decided",
				Payload: []byte(`{"a":2}`), Status: "pending", MaxAttempts: 4,
			},
		}

		require.NoError(t, New(db).CreateNotificationDeliveries(t.Context(), deliveries))

		assert.Equal(t, 1, queries)
		for _, d := range deliveries {
			assert.NotEmpty(t, d.ID)
		}
		require.NotNil(t, deliveries[0].NextRetryAt)
		assert.Equal(t, retryAt, *deliveries[0].NextRetryAt)
		assert.Equal(t, "dedupe-1", deliveries[0].DedupeKey)
		assert.Equal(t, now, deliveries[0].CreatedAt)
		assert.Equal(t, now.Add(time.Second), deliveries[0].UpdatedAt)
		assert.Equal(t, "given-id", deliveries[1].ID)
		assert.Nil(t, deliveries[1].NextRetryAt)
		assert.Equal(t, now.Add(2*time.Second), deliveries[1].CreatedAt)
		assert.Equal(t, now.Add(3*time.Second), deliveries[1].UpdatedAt)

		require.Len(t, argsSeen, 9)
		assert.Equal(t, []string{deliveries[0].ID, "given-id"}, argsSeen[0])
		assert.Equal(t, []string{"channel-1", "channel-2"}, argsSeen[1])
		assert.Equal(t, []string{"project-1", "project-1"}, argsSeen[2])
		assert.Equal(t, []string{"approval.requested", "approval.decided"}, argsSeen[3])
		assert.Equal(t, []string{`{"a":1}`, `{"a":2}`}, argsSeen[4])
		assert.Equal(t, []string{"pending", "pending"}, argsSeen[5])
		assert.Equal(t, []int{3, 4}, argsSeen[6])
		nextRetries := mustBe[[]*time.Time](argsSeen[7])
		require.Len(t, nextRetries, 2)
		require.NotNil(t, nextRetries[0])
		assert.Equal(t, retryAt, *nextRetries[0])
		assert.Nil(t, nextRetries[1])
		assert.Equal(t, []string{"dedupe-1", ""}, argsSeen[8])
	})

	t.Run("a skipped duplicate keeps its zero timestamps", func(t *testing.T) {
		t.Parallel()
		now := time.Now().UTC()
		var id0 string
		db := &mockDBTX{queryFn: func(_ context.Context, _ string, args ...any) (pgx.Rows, error) {
			id0 = args[0].([]string)[0]
			return &mockRows{scanFns: []func(dest ...any) error{
				func(dest ...any) error {
					*mustBe[*string](dest[0]) = id0
					*mustBe[*time.Time](dest[1]) = now
					*mustBe[*time.Time](dest[2]) = now
					return nil
				},
			}}, nil
		}}
		first := &domain.NotificationDelivery{
			ChannelID: "channel-1", ProjectID: "project-1", Status: "pending", MaxAttempts: 3, DedupeKey: "dup",
		}
		duplicate := &domain.NotificationDelivery{
			ChannelID: "channel-1", ProjectID: "project-1", Status: "pending", MaxAttempts: 3, DedupeKey: "dup",
		}
		require.NoError(t, New(db).CreateNotificationDeliveries(t.Context(), []*domain.NotificationDelivery{first, duplicate}))
		assert.Equal(t, now, first.CreatedAt)
		assert.True(t, duplicate.CreatedAt.IsZero())
		assert.True(t, duplicate.UpdatedAt.IsZero())
	})

	t.Run("rows of more than one project fail before the statement", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			t.Fatal("mixed-project batch reached the database")
			return nil, nil
		}}
		err := New(db).CreateNotificationDeliveries(t.Context(), []*domain.NotificationDelivery{
			{ChannelID: "channel-1", ProjectID: "project-1"},
			{ChannelID: "channel-2", ProjectID: "project-2"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "more than one project")
	})

	t.Run("statement errors are returned", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return nil, errors.New("connection refused")
		}}
		err := New(db).CreateNotificationDeliveries(t.Context(), []*domain.NotificationDelivery{
			{ChannelID: "channel-1", ProjectID: "project-1"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "connection refused")
	})
}
