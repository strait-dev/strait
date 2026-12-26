package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func fillDebouncePendingDest(dest []any, id string, createdAt time.Time, withOptionalFields bool) {
	fireAt := createdAt.Add(time.Minute)
	tags := []byte(`{"tags":["a"]}`)

	*mustBe[*string](dest[0]) = id
	*mustBe[*string](dest[1]) = "job-1"
	*mustBe[*string](dest[2]) = "project-1"
	*mustBe[*string](dest[3]) = "debounce-key"
	*mustBe[*json.RawMessage](dest[4]) = json.RawMessage(`{"payload":true}`)
	*mustBe[*[]byte](dest[5]) = tags
	*mustBe[*int](dest[6]) = 7
	if withOptionalFields {
		concurrencyKey := "concurrency-1"
		ttlSecs := 60
		createdBy := "user-1"
		*mustBe[**string](dest[7]) = &concurrencyKey
		*mustBe[**int](dest[8]) = &ttlSecs
		*mustBe[**string](dest[10]) = &createdBy
	}
	*mustBe[*string](dest[9]) = "api"
	*mustBe[*time.Time](dest[11]) = fireAt
	*mustBe[*time.Time](dest[12]) = createdAt
}

func TestDebouncePendingStore(t *testing.T) {
	t.Parallel()

	t.Run("upserts debounce pending with generated id and nullable fields", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		var capturedArgs []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO debounce_pending")
				require.Contains(t, sql, "ON CONFLICT")
				capturedArgs = append([]any(nil), args...)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*string](dest[0]) = mustBe[string](args[0])
					*mustBe[*time.Time](dest[1]) = createdAt
					*mustBe[*time.Time](dest[2]) = createdAt.Add(time.Minute)
					return nil
				}}
			},
		}
		d := &domain.DebouncePending{
			JobID:       "job-1",
			ProjectID:   "project-1",
			DebounceKey: "debounce-key",
			Payload:     json.RawMessage(`{"payload":true}`),
			Tags:        json.RawMessage(`{"tags":["a"]}`),
			Priority:    7,
			TriggeredBy: "api",
			FireAt:      createdAt.Add(time.Minute),
		}

		require.NoError(t, New(db).UpsertDebouncePending(context.Background(), d))
		require.NotEmpty(t, d.ID)
		require.Equal(t, createdAt, d.CreatedAt)
		require.Equal(t, d.ID, capturedArgs[0])
		require.Nil(t, capturedArgs[7])
		require.Nil(t, capturedArgs[10])

		scanErr := errors.New("upsert failed")
		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return scanErr }}
		}
		err := New(db).UpsertDebouncePending(context.Background(), d)
		require.ErrorContains(t, err, "upsert debounce pending")
		require.ErrorIs(t, err, scanErr)
	})

	t.Run("upserts debounce pending preserves custom id and optional fields", func(t *testing.T) {
		t.Parallel()

		ttlSecs := 60
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, _ string, args ...any) pgx.Row {
				require.Equal(t, "debounce-1", args[0])
				require.Equal(t, "concurrency-1", *mustBe[*string](args[7]))
				require.Equal(t, &ttlSecs, args[8])
				require.Equal(t, "user-1", *mustBe[*string](args[10]))
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*string](dest[0]) = "debounce-1"
					*mustBe[*time.Time](dest[1]) = time.Now().UTC()
					return nil
				}}
			},
		}
		d := &domain.DebouncePending{
			ID:             "debounce-1",
			ConcurrencyKey: "concurrency-1",
			TTLSecs:        &ttlSecs,
			CreatedBy:      "user-1",
		}

		require.NoError(t, New(db).UpsertDebouncePending(context.Background(), d))
		require.Equal(t, "debounce-1", d.ID)
	})

	t.Run("lists due debounce pending and scans optional fields", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "row_number() OVER")
				require.Equal(t, []any{[]string{"project-held"}, []string{"job-held"}, []string{"debounce-held"}, DueDebouncePage}, args)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						fillDebouncePendingDest(dest, "debounce-1", createdAt, true)
						return nil
					},
				}}, nil
			},
		}

		got, err := New(db).ListDueDebouncePending(context.Background(), HeldDebounces{
			ProjectIDs: []string{"project-held"}, JobIDs: []string{"job-held"}, IDs: []string{"debounce-held"},
		})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, "debounce-1", got[0].ID)
		require.Equal(t, "concurrency-1", got[0].ConcurrencyKey)
		require.Equal(t, "user-1", got[0].CreatedBy)
		require.NotNil(t, got[0].TTLSecs)
		require.JSONEq(t, `{"tags":["a"]}`, string(got[0].Tags))
	})

	t.Run("list due debounce pending maps query scan and row errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			queryErr   error
			scanErr    error
			rowErr     error
			wantString string
		}{
			{name: "query", queryErr: errors.New("query failed"), wantString: "list due debounce pending"},
			{name: "scan", scanErr: errors.New("scan failed"), wantString: "list due debounce pending scan"},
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

				_, err := New(db).ListDueDebouncePending(context.Background(), HeldDebounces{})
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})

	t.Run("claims due debounce pending", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "fire_at <= NOW()")
				require.Equal(t, []any{"debounce-1"}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					fillDebouncePendingDest(dest, "debounce-1", createdAt, false)
					return nil
				}}
			},
		}

		got, ok, err := New(db).ClaimDueDebouncePending(context.Background(), "debounce-1")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "debounce-1", got.ID)
		require.Empty(t, got.ConcurrencyKey)
		require.Empty(t, got.CreatedBy)
		require.Nil(t, got.TTLSecs)

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}
		got, ok, err = New(db).ClaimDueDebouncePending(context.Background(), "missing")
		require.NoError(t, err)
		require.False(t, ok)
		require.Nil(t, got)

		scanErr := errors.New("claim failed")
		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return scanErr }}
		}
		_, _, err = New(db).ClaimDueDebouncePending(context.Background(), "debounce-1")
		require.ErrorContains(t, err, "claim due debounce pending")
		require.ErrorIs(t, err, scanErr)
	})
}

func TestDebouncePendingMutations(t *testing.T) {
	t.Parallel()

	t.Run("deletes debounce pending", func(t *testing.T) {
		t.Parallel()

		var capturedArgs []any
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "DELETE FROM debounce_pending")
				capturedArgs = append([]any(nil), args...)
				return pgconn.NewCommandTag("DELETE 1"), nil
			},
		}
		require.NoError(t, New(db).DeleteDebouncePending(context.Background(), "debounce-1"))
		require.Equal(t, []any{"debounce-1"}, capturedArgs)

		execErr := errors.New("delete failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, execErr
		}
		err := New(db).DeleteDebouncePending(context.Background(), "debounce-1")
		require.ErrorContains(t, err, "delete debounce pending")
		require.ErrorIs(t, err, execErr)
	})

	t.Run("complete and reschedule report affected rows", func(t *testing.T) {
		t.Parallel()

		fireAt := time.Now().UTC()
		tests := []struct {
			name string
			call func(*Queries) (bool, error)
		}{
			{
				name: "complete",
				call: func(q *Queries) (bool, error) {
					return q.CompleteDebouncePending(context.Background(), "debounce-1", fireAt)
				},
			},
			{
				name: "reschedule",
				call: func(q *Queries) (bool, error) {
					return q.RescheduleDebouncePending(context.Background(), "debounce-1", fireAt, time.Minute)
				},
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
						return pgconn.NewCommandTag("UPDATE 1"), nil
					},
				}
				ok, err := tc.call(New(db))
				require.NoError(t, err)
				require.True(t, ok)

				db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
					return pgconn.NewCommandTag("UPDATE 0"), nil
				}
				ok, err = tc.call(New(db))
				require.NoError(t, err)
				require.False(t, ok)

				execErr := errors.New("exec failed")
				db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
					return pgconn.CommandTag{}, execErr
				}
				_, err = tc.call(New(db))
				require.ErrorContains(t, err, tc.name+" debounce pending")
				require.ErrorIs(t, err, execErr)
			})
		}
	})

	t.Run("inserts debounce pending if absent with generated id and nullable fields", func(t *testing.T) {
		t.Parallel()

		var capturedArgs []any
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "INSERT INTO debounce_pending")
				require.Contains(t, sql, "ON CONFLICT")
				capturedArgs = append([]any(nil), args...)
				return pgconn.NewCommandTag("INSERT 0 1"), nil
			},
		}
		d := &domain.DebouncePending{}

		ok, err := New(db).InsertDebouncePendingIfAbsent(context.Background(), d)
		require.NoError(t, err)
		require.True(t, ok)
		require.NotEmpty(t, d.ID)
		require.Equal(t, d.ID, capturedArgs[0])
		require.Nil(t, capturedArgs[7])
		require.Nil(t, capturedArgs[10])

		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("INSERT 0 0"), nil
		}
		ok, err = New(db).InsertDebouncePendingIfAbsent(context.Background(), d)
		require.NoError(t, err)
		require.False(t, ok)

		execErr := errors.New("insert failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, execErr
		}
		_, err = New(db).InsertDebouncePendingIfAbsent(context.Background(), d)
		require.ErrorContains(t, err, "insert debounce pending if absent")
		require.ErrorIs(t, err, execErr)
	})

	t.Run("nilIfEmpty returns nil only for empty strings", func(t *testing.T) {
		t.Parallel()

		require.Nil(t, nilIfEmpty(""))
		got := nilIfEmpty("value")
		require.NotNil(t, got)
		require.Equal(t, "value", *got)
	})
}
