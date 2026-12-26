package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

type partitionTx struct {
	fakeTx

	commitErr  error
	rollbacked bool
	committed  bool
}

func (tx *partitionTx) Commit(context.Context) error {
	tx.committed = true
	return tx.commitErr
}

func (tx *partitionTx) Rollback(context.Context) error {
	tx.rollbacked = true
	return nil
}

type partitionBeginner struct {
	mockDBTX

	tx       pgx.Tx
	beginErr error
}

func (b *partitionBeginner) Begin(context.Context) (pgx.Tx, error) {
	if b.beginErr != nil {
		return nil, b.beginErr
	}
	return b.tx, nil
}

func TestPartitionExists(t *testing.T) {
	t.Parallel()

	t.Run("partition exists maps scan errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*bool](dest[0]) = true
					return nil
				}}
			},
		}
		got, err := New(db).PartitionExists(context.Background(), "p1")
		require.NoError(t, err)
		require.True(t, got)

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return errors.New("scan failed") }}
		}
		_, err = New(db).PartitionExists(context.Background(), "p1")
		require.ErrorContains(t, err, "check partition p1")
	})
}

func TestPartitionListsAndCounts(t *testing.T) {
	t.Parallel()

	t.Run("lists outbox history partitions", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						*mustBe[*string](dest[0]) = "enqueue_outbox_history_p2026_01"
						return nil
					},
				}}, nil
			},
		}
		partitions, err := New(db).ListOutboxHistoryPartitions(context.Background())
		require.NoError(t, err)
		require.Equal(t, []string{"enqueue_outbox_history_p2026_01"}, partitions)
	})

	t.Run("list outbox history partitions maps query scan and row errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			queryErr   error
			scanErr    error
			rowErr     error
			wantString string
		}{
			{name: "query", queryErr: errors.New("query failed"), wantString: "list outbox history partitions"},
			{name: "scan", scanErr: errors.New("scan failed"), wantString: "scan"},
			{name: "rows", rowErr: errors.New("rows failed"), wantString: "rows failed"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
						if tc.queryErr != nil {
							return nil, tc.queryErr
						}
						rows := &mockRows{err: tc.rowErr}
						if tc.scanErr != nil {
							rows.scanFns = []func(dest ...any) error{func(...any) error { return tc.scanErr }}
						}
						return rows, nil
					},
				}
				_, err := New(db).ListOutboxHistoryPartitions(context.Background())
				require.ErrorContains(t, err, tc.wantString)
			})
		}

		db := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return nil, pgx.ErrNoRows
			},
		}
		got, err := New(db).ListOutboxHistoryPartitions(context.Background())
		require.NoError(t, err)
		require.Nil(t, got)
	})

	t.Run("counts and estimates partition rows", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				return &mockRow{scanFn: func(dest ...any) error {
					if strings.Contains(sql, "COUNT(*)") {
						require.Empty(t, args)
						*mustBe[*int64](dest[0]) = 11
						return nil
					}
					require.Equal(t, []any{"enqueue_outbox_history_p2026_01"}, args)
					*mustBe[*int64](dest[0]) = 12
					return nil
				}}
			},
		}
		q := New(db)
		count, err := q.PartitionRowCount(context.Background(), "enqueue_outbox_history_p2026_01")
		require.NoError(t, err)
		require.Equal(t, int64(11), count)
		estimate, err := q.PartitionEstimatedRowCount(context.Background(), "enqueue_outbox_history_p2026_01")
		require.NoError(t, err)
		require.Equal(t, int64(12), estimate)

		_, err = q.PartitionRowCount(context.Background(), "bad-name")
		require.ErrorContains(t, err, "partition row count")

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return errors.New("scan failed") }}
		}
		_, err = q.PartitionRowCount(context.Background(), "enqueue_outbox_history_p2026_01")
		require.ErrorContains(t, err, "partition row count enqueue_outbox_history_p2026_01")
		_, err = q.PartitionEstimatedRowCount(context.Background(), "enqueue_outbox_history_p2026_01")
		require.ErrorContains(t, err, "partition estimated row count enqueue_outbox_history_p2026_01")
	})
}

func TestPartitionDropWithTimeout(t *testing.T) {
	t.Parallel()

	t.Run("drop partition requires transaction support", func(t *testing.T) {
		t.Parallel()

		err := New(&mockDBTX{}).DropPartitionWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
		require.ErrorContains(t, err, "does not support transactions")
		_, err = New(&mockDBTX{}).DropPartitionIfEmptyWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
		require.ErrorContains(t, err, "does not support transactions")
	})

	t.Run("drop partition handles begin and setup errors", func(t *testing.T) {
		t.Parallel()

		db := &partitionBeginner{beginErr: errors.New("begin failed")}
		err := New(db).DropPartitionWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
		require.ErrorContains(t, err, "begin tx")

		tx := &partitionTx{}
		tx.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, errors.New("timeout failed")
		}
		err = New(&partitionBeginner{tx: tx}).DropPartitionWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
		require.ErrorContains(t, err, "set lock_timeout")
		require.True(t, tx.rollbacked)

		tx = &partitionTx{}
		err = New(&partitionBeginner{tx: tx}).DropPartitionWithTimeout(context.Background(), "bad-name", time.Second)
		require.ErrorContains(t, err, "invalid name")
		require.True(t, tx.rollbacked)
	})

	t.Run("drop partition verifies managed child and commits", func(t *testing.T) {
		t.Parallel()

		tx := &partitionTx{}
		var execs []string
		tx.execFn = func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			execs = append(execs, sql)
			return pgconn.NewCommandTag("OK"), nil
		}
		tx.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				*mustBe[*bool](dest[0]) = true
				return nil
			}}
		}

		err := New(&partitionBeginner{tx: tx}).DropPartitionWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", 1500*time.Millisecond)
		require.NoError(t, err)
		require.True(t, tx.committed)
		require.Contains(t, execs[0], "SET LOCAL lock_timeout = 1500")
		require.Contains(t, execs[1], "outbox_drop_partition")
	})

	t.Run("drop partition maps verify drop and commit errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			queryErr   error
			known      bool
			dropErr    error
			commitErr  error
			wantString string
		}{
			{name: "verify error", queryErr: errors.New("verify failed"), wantString: "verify parent"},
			{name: "unknown child", known: false, wantString: "not a managed history partition"},
			{name: "drop error", known: true, dropErr: errors.New("drop failed"), wantString: "drop partition enqueue_outbox_history_p2026_01"},
			{name: "commit error", known: true, commitErr: errors.New("commit failed"), wantString: "commit"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				tx := &partitionTx{commitErr: tc.commitErr}
				var execCalls int
				tx.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
					execCalls++
					if execCalls == 2 && tc.dropErr != nil {
						return pgconn.CommandTag{}, tc.dropErr
					}
					return pgconn.NewCommandTag("OK"), nil
				}
				tx.queryRowFn = func(context.Context, string, ...any) pgx.Row {
					return &mockRow{scanFn: func(dest ...any) error {
						if tc.queryErr != nil {
							return tc.queryErr
						}
						*mustBe[*bool](dest[0]) = tc.known
						return nil
					}}
				}

				err := New(&partitionBeginner{tx: tx}).DropPartitionWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})
}

func TestPartitionDropIfEmptyWithTimeout(t *testing.T) {
	t.Parallel()

	t.Run("drops empty managed partition", func(t *testing.T) {
		t.Parallel()

		tx := &partitionTx{}
		var execs []string
		tx.execFn = func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			execs = append(execs, sql)
			return pgconn.NewCommandTag("OK"), nil
		}
		var queryCalls int
		tx.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			queryCalls++
			return &mockRow{scanFn: func(dest ...any) error {
				if queryCalls == 1 {
					*mustBe[*bool](dest[0]) = true
					return nil
				}
				*mustBe[*int64](dest[0]) = 0
				return nil
			}}
		}

		dropped, err := New(&partitionBeginner{tx: tx}).DropPartitionIfEmptyWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
		require.NoError(t, err)
		require.True(t, dropped)
		require.True(t, tx.committed)
		require.Contains(t, execs[1], "LOCK TABLE")
		require.Contains(t, execs[2], "app.platform_scope", "the count sees every row")
		require.Contains(t, execs[3], "outbox_drop_partition")
	})

	t.Run("keeps non-empty managed partition", func(t *testing.T) {
		t.Parallel()

		tx := &partitionTx{}
		tx.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("OK"), nil
		}
		var queryCalls int
		tx.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			queryCalls++
			return &mockRow{scanFn: func(dest ...any) error {
				if queryCalls == 1 {
					*mustBe[*bool](dest[0]) = true
					return nil
				}
				*mustBe[*int64](dest[0]) = 4
				return nil
			}}
		}

		dropped, err := New(&partitionBeginner{tx: tx}).DropPartitionIfEmptyWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
		require.NoError(t, err)
		require.False(t, dropped)
		require.True(t, tx.committed)
	})

	t.Run("drop empty partition maps setup and validation errors", func(t *testing.T) {
		t.Parallel()

		tx := &partitionTx{}
		tx.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, errors.New("timeout failed")
		}
		_, err := New(&partitionBeginner{tx: tx}).DropPartitionIfEmptyWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
		require.ErrorContains(t, err, "set lock_timeout")

		tx = &partitionTx{}
		_, err = New(&partitionBeginner{tx: tx}).DropPartitionIfEmptyWithTimeout(context.Background(), "bad-name", time.Second)
		require.ErrorContains(t, err, "invalid name")

		tx = &partitionTx{}
		var execCalls int
		tx.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			execCalls++
			if execCalls == 2 {
				return pgconn.CommandTag{}, errors.New("lock failed")
			}
			return pgconn.NewCommandTag("OK"), nil
		}
		_, err = New(&partitionBeginner{tx: tx}).DropPartitionIfEmptyWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
		require.ErrorContains(t, err, "lock enqueue_outbox_history_p2026_01")
	})

	t.Run("drop empty partition maps verify count drop and commit errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			queryErr   error
			known      bool
			count      int64
			dropErr    error
			commitErr  error
			wantString string
		}{
			{name: "verify error", queryErr: errors.New("verify failed"), wantString: "verify parent"},
			{name: "unknown child", known: false, wantString: "not a managed history partition"},
			{name: "count error", known: true, queryErr: errors.New("count failed"), wantString: "verify parent"},
			{name: "drop error", known: true, dropErr: errors.New("drop failed"), wantString: "drop empty partition enqueue_outbox_history_p2026_01"},
			{name: "commit after drop error", known: true, commitErr: errors.New("commit failed"), wantString: "commit"},
			{name: "commit after non-empty error", known: true, count: 4, commitErr: errors.New("commit failed"), wantString: "commit after non-empty count"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				tx := &partitionTx{commitErr: tc.commitErr}
				var execCalls int
				tx.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
					execCalls++
					if execCalls == 4 && tc.dropErr != nil {
						return pgconn.CommandTag{}, tc.dropErr
					}
					return pgconn.NewCommandTag("OK"), nil
				}
				var queryCalls int
				tx.queryRowFn = func(context.Context, string, ...any) pgx.Row {
					queryCalls++
					return &mockRow{scanFn: func(dest ...any) error {
						if tc.queryErr != nil {
							return tc.queryErr
						}
						if queryCalls == 1 {
							*mustBe[*bool](dest[0]) = tc.known
							return nil
						}
						*mustBe[*int64](dest[0]) = tc.count
						return nil
					}}
				}

				_, err := New(&partitionBeginner{tx: tx}).DropPartitionIfEmptyWithTimeout(context.Background(), "enqueue_outbox_history_p2026_01", time.Second)
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})
}
