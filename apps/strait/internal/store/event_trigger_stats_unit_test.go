package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestGetEventTriggerStats(t *testing.T) {
	t.Parallel()

	t.Run("returns aggregate counts and average wait duration", func(t *testing.T) {
		t.Parallel()

		var calls int
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Equal(t, []any{unitScopeProjectID, unitScopeEnvironmentID}, args)
				calls++
				return &mockRow{scanFn: func(dest ...any) error {
					if strings.Contains(sql, "COUNT(*)") {
						*mustBe[*int](dest[0]) = 10
						*mustBe[*int](dest[1]) = 4
						*mustBe[*int](dest[2]) = 3
						*mustBe[*int](dest[3]) = 2
						*mustBe[*int](dest[4]) = 1
						return nil
					}
					*mustBe[*float64](dest[0]) = 12.5
					return nil
				}}
			},
		}

		got, err := New(db).GetEventTriggerStatsScoped(context.Background(), scopedEnvironment())
		require.NoError(t, err)
		require.Equal(t, 2, calls)
		require.Equal(t, &EventTriggerStats{
			TotalCount:      10,
			WaitingCount:    4,
			ReceivedCount:   3,
			TimedOutCount:   2,
			CanceledCount:   1,
			AvgWaitDuration: 12.5,
		}, got)
	})

	t.Run("wraps count query errors", func(t *testing.T) {
		t.Parallel()

		countErr := errors.New("count failed")
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return countErr }}
			},
		}

		_, err := New(db).GetEventTriggerStatsScoped(context.Background(), scopedProject(unitScopeProjectID))
		require.ErrorContains(t, err, "count event triggers")
		require.ErrorIs(t, err, countErr)
	})

	t.Run("wraps average query errors", func(t *testing.T) {
		t.Parallel()

		var calls int
		avgErr := errors.New("avg failed")
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				calls++
				return &mockRow{scanFn: func(dest ...any) error {
					if calls == 1 {
						*mustBe[*int](dest[0]) = 1
						*mustBe[*int](dest[1]) = 0
						*mustBe[*int](dest[2]) = 1
						*mustBe[*int](dest[3]) = 0
						*mustBe[*int](dest[4]) = 0
						return nil
					}
					return avgErr
				}}
			},
		}

		_, err := New(db).GetEventTriggerStatsScoped(context.Background(), scopedProject(unitScopeProjectID))
		require.ErrorContains(t, err, "avg wait duration")
		require.ErrorIs(t, err, avgErr)
	})
}
