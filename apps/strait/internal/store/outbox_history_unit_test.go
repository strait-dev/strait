package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestOutboxHistoryMaintenance(t *testing.T) {
	t.Parallel()

	t.Run("archives consumed outbox rows with retention cutoff", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO enqueue_outbox_history")
				require.Contains(t, sql, "DELETE FROM outbox_claims")
				require.Len(t, args, 2)
				require.WithinDuration(t, time.Now().Add(-time.Hour), mustBe[time.Time](args[0]), time.Second)
				require.Equal(t, 25, args[1])
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*int64](dest[0]) = 3
					*mustBe[*int64](dest[1]) = 3
					return nil
				}}
			},
		}

		got, err := New(db).ArchiveConsumedOutboxBatch(context.Background(), time.Hour, 25)
		require.NoError(t, err)
		require.Equal(t, int64(3), got)
	})

	t.Run("archive consumed outbox rows wraps errors", func(t *testing.T) {
		t.Parallel()

		scanErr := errors.New("archive failed")
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return scanErr }}
			},
		}

		_, err := New(db).ArchiveConsumedOutboxBatch(context.Background(), time.Hour, 25)
		require.ErrorContains(t, err, "archive consumed outbox batch")
		require.ErrorIs(t, err, scanErr)
	})

	t.Run("deletes outbox history past retention", func(t *testing.T) {
		t.Parallel()

		cutoff := time.Now().UTC()
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "DELETE FROM enqueue_outbox_history")
				require.Equal(t, []any{cutoff, 50}, args)
				return pgconn.NewCommandTag("DELETE 7"), nil
			},
		}

		got, err := New(db).DeleteOutboxHistoryPastRetention(context.Background(), cutoff, 50)
		require.NoError(t, err)
		require.Equal(t, int64(7), got)

		execErr := errors.New("delete failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, execErr
		}
		_, err = New(db).DeleteOutboxHistoryPastRetention(context.Background(), cutoff, 50)
		require.ErrorContains(t, err, "delete outbox history past retention")
		require.ErrorIs(t, err, execErr)
	})

	t.Run("ensures current and future outbox history partitions", func(t *testing.T) {
		t.Parallel()

		var months []any
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "enqueue_outbox_history_add_partition")
				require.Len(t, args, 1)
				months = append(months, args[0])
				return pgconn.NewCommandTag("SELECT 1"), nil
			},
		}

		require.NoError(t, New(db).EnsureOutboxHistoryPartitions(context.Background(), 1))
		require.Len(t, months, 2)
		require.NotEqual(t, months[0], months[1])
	})

	t.Run("ensure outbox history partitions wraps exec errors", func(t *testing.T) {
		t.Parallel()

		execErr := errors.New("create failed")
		db := &mockDBTX{
			execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
				return pgconn.CommandTag{}, execErr
			},
		}

		err := New(db).EnsureOutboxHistoryPartitions(context.Background(), 0)
		require.ErrorContains(t, err, "ensure outbox history partition ")
		require.ErrorIs(t, err, execErr)
	})

	t.Run("purges old quarantined rows", func(t *testing.T) {
		t.Parallel()

		cutoff := time.Now().UTC()
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "consumed_at < $1")
				require.Equal(t, []any{cutoff, 25}, args)
				return pgconn.NewCommandTag("DELETE 4"), nil
			},
		}

		got, err := New(db).PurgeQuarantinedOutboxOlderThan(context.Background(), cutoff, 25)
		require.NoError(t, err)
		require.Equal(t, int64(4), got)

		execErr := errors.New("exec failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, execErr
		}
		_, err = New(db).PurgeQuarantinedOutboxOlderThan(context.Background(), cutoff, 25)
		require.ErrorContains(t, err, "purge stale quarantined outbox")
	})
}
