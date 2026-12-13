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

	"strait/internal/domain"
)

func dlqRunScanFn(now time.Time, includeOptional bool) func(dest ...any) error {
	return func(dest ...any) error {
		fillRunScanDest(dest, now, includeOptional)
		*mustBe[*domain.RunStateName](dest[3]) = domain.RunStateDeadLetter
		return nil
	}
}

func TestDLQListAndDepthUnit(t *testing.T) {
	t.Parallel()

	t.Run("lists dead-letter runs with default limit and cursor", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		cursor := now.Add(-time.Hour)
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "r.state = 'dead_letter'")
				require.Contains(t, sql, "r.created_at < $2")
				require.Equal(t, []any{unitScopeProjectID, cursor, 50}, args)
				return &mockRows{scanFns: []func(dest ...any) error{dlqRunScanFn(now, true)}}, nil
			},
		}

		got, err := New(db).ListDeadLetterRunsScoped(context.Background(), scopedProject(unitScopeProjectID), 0, &domain.PageCursor{CreatedAt: cursor})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, domain.RunStateDeadLetter, got[0].Status)
		require.Equal(t, "replay-1", got[0].ReplayOfRunID)
	})

	t.Run("filtered list normalizes optional filters", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		jobID := "job-1"
		emptyJobID := ""
		masked := true
		cursor := now.Add(-time.Minute)
		calls := 0
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				calls++
				require.Contains(t, sql, "$2::uuid IS NULL OR r.definition_id = $2::uuid")
				require.Contains(t, sql, "$3::bool IS NULL")
				if calls == 1 {
					require.Contains(t, sql, "r.created_at < $4")
					require.Equal(t, []any{unitScopeProjectID, "job-1", &masked, cursor, 25}, args)
				} else {
					require.NotContains(t, sql, "r.created_at <")
					require.Nil(t, args[1])
					require.Nil(t, args[2])
					require.Equal(t, 50, args[3])
				}
				return &mockRows{scanFns: []func(dest ...any) error{dlqRunScanFn(now, false)}}, nil
			},
		}
		q := New(db)

		got, err := q.ListDeadLetterRunsFilteredScoped(context.Background(), scopedProject(unitScopeProjectID), &jobID, &masked, 25, &domain.PageCursor{CreatedAt: cursor})
		require.NoError(t, err)
		require.Len(t, got, 1)

		got, err = q.ListDeadLetterRunsFilteredScoped(context.Background(), scopedProject(unitScopeProjectID), &emptyJobID, nil, 0, nil)
		require.NoError(t, err)
		require.Len(t, got, 1)
	})

	t.Run("list methods map query scan and row errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			filtered   bool
			queryErr   error
			scanErr    error
			rowsErr    error
			wantString string
		}{
			{name: "list query", queryErr: errors.New("query failed"), wantString: "list dead letter runs"},
			{name: "list scan", scanErr: errors.New("scan failed"), wantString: "list dead letter runs scan"},
			{name: "list rows", rowsErr: errors.New("rows failed"), wantString: "list dead letter runs rows"},
			{name: "filtered query", filtered: true, queryErr: errors.New("query failed"), wantString: "list dead letter runs filtered"},
			{name: "filtered scan", filtered: true, scanErr: errors.New("scan failed"), wantString: "list dead letter runs filtered scan"},
			{name: "filtered rows", filtered: true, rowsErr: errors.New("rows failed"), wantString: "list dead letter runs filtered rows"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
						if tt.queryErr != nil {
							return nil, tt.queryErr
						}
						rows := &mockRows{err: tt.rowsErr}
						if tt.scanErr != nil {
							rows.scanFns = []func(dest ...any) error{func(...any) error { return tt.scanErr }}
						}
						return rows, nil
					},
				}
				if tt.filtered {
					_, err := New(db).ListDeadLetterRunsFilteredScoped(context.Background(), scopedProject(unitScopeProjectID), nil, nil, 10, nil)
					require.ErrorContains(t, err, tt.wantString)
					return
				}
				_, err := New(db).ListDeadLetterRunsScoped(context.Background(), scopedProject(unitScopeProjectID), 10, nil)
				require.ErrorContains(t, err, tt.wantString)
			})
		}
	})

	t.Run("lists dlq depth by job", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "HAVING count(*) >= j.dlq_alert_threshold")
				require.Empty(t, args)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						*mustBe[*string](dest[0]) = "job-1"
						*mustBe[*string](dest[1]) = "https://example.com/webhook"
						*mustBe[*int](dest[2]) = 5
						*mustBe[*int](dest[3]) = 3
						return nil
					},
				}}, nil
			},
		}

		got, err := New(db).ListDLQDepthByJob(context.Background())
		require.NoError(t, err)
		require.Equal(t, []DLQJobDepth{{
			JobID:             "job-1",
			WebhookURL:        "https://example.com/webhook",
			DLQCount:          5,
			DLQAlertThreshold: 3,
		}}, got)
	})
}

func TestDLQUnmaskAndPurgeUnit(t *testing.T) {
	t.Parallel()

	t.Run("unmasks and purges guarded dead-letter rows", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryFn: unitRunInScope("run-1"),
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "UPDATE runs SET visible_until = NULL")
				require.Contains(t, sql, "state = 'dead_letter'")
				require.Equal(t, []any{"run-1"}, args)
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "DELETE FROM runs")
				require.Contains(t, sql, "state = 'dead_letter'")
				require.Equal(t, []any{"run-1"}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*int64](dest[0]) = 1
					return nil
				}}
			},
		}
		q := New(db)

		require.NoError(t, q.UnmaskDLQRun(context.Background(), scopedProject(unitScopeProjectID), "run-1"))
		require.NoError(t, q.PurgeDLQRun(context.Background(), scopedProject(unitScopeProjectID), "run-1"))
	})

	t.Run("unmask and purge disambiguate empty returning", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			purge      bool
			loadStatus domain.RunStateName
			loadErr    error
			wantErr    error
			wantString string
		}{
			{name: "unmask not found", loadErr: pgx.ErrNoRows, wantErr: ErrRunNotFound},
			{name: "unmask conflict", loadStatus: domain.RunStateCompleted, wantErr: ErrRunConflict, wantString: "expected dead_letter"},
			{name: "purge not found", purge: true, loadErr: pgx.ErrNoRows, wantErr: ErrRunNotFound},
			{name: "purge conflict", purge: true, loadStatus: domain.RunStateQueued, wantErr: ErrRunConflict, wantString: "expected dead_letter"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryFn: unitRunInScope("run-1"),
					execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
						return pgconn.NewCommandTag("UPDATE 0"), nil
					},
					queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
						if strings.Contains(sql, "DELETE FROM runs") {
							return &mockRow{scanFn: func(...any) error { return nil }}
						}
						return &mockRow{scanFn: func(dest ...any) error {
							if tt.loadErr != nil {
								return tt.loadErr
							}
							*mustBe[*domain.RunStateName](dest[0]) = tt.loadStatus
							*mustBe[*int](dest[1]) = 2
							return nil
						}}
					},
				}
				var err error
				if tt.purge {
					err = New(db).PurgeDLQRun(context.Background(), scopedProject(unitScopeProjectID), "run-1")
				} else {
					err = New(db).UnmaskDLQRun(context.Background(), scopedProject(unitScopeProjectID), "run-1")
				}
				require.ErrorIs(t, err, tt.wantErr)
				if tt.wantString != "" {
					require.ErrorContains(t, err, tt.wantString)
				}
			})
		}
	})
}
