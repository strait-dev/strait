package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func trigMustLoad(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	require.NoError(t, err)
	return loc
}

// trigNextFires returns the next n fire instants of expr after from, using the
// same parser the scheduler registers entries with.
func trigNextFires(t *testing.T, expr string, from time.Time, n int) []time.Time {
	t.Helper()
	schedule, err := newTrigDSTParser().Parse(expr)
	require.NoError(t, err)
	fires := make([]time.Time, 0, n)
	cursor := from
	for range n {
		cursor = schedule.Next(cursor)
		require.False(t, cursor.IsZero(), "schedule %q returned no next fire after %s", expr, fires)
		fires = append(fires, cursor)
	}
	return fires
}

func TestTRIG016_SpringForwardGap(t *testing.T) {
	t.Parallel()
	ny := trigMustLoad(t, "America/New_York")
	beforeGapDay := time.Date(2026, time.March, 7, 12, 0, 0, 0, ny)

	t.Run("TRIG-016 daily 09:00 across the gap day fires once at the correct wall time", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "CRON_TZ=America/New_York 0 9 * * *", beforeGapDay, 3)
		want := []time.Time{
			time.Date(2026, time.March, 8, 13, 0, 0, 0, time.UTC),
			time.Date(2026, time.March, 9, 13, 0, 0, 0, time.UTC),
			time.Date(2026, time.March, 10, 13, 0, 0, 0, time.UTC),
		}
		for i := range want {
			assert.True(t, want[i].Equal(fires[i]), "fire %d: got %s want %s", i, fires[i].UTC(), want[i])
			assert.Equal(t, 9, fires[i].In(ny).Hour())
		}
	})

	t.Run("TRIG-016 a nonexistent 02:30 fires once at the first valid minute after the gap", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "CRON_TZ=America/New_York 30 2 * * *", beforeGapDay, 3)
		gapEnd := time.Date(2026, time.March, 8, 7, 0, 0, 0, time.UTC) // 03:00 EDT
		assert.True(t, gapEnd.Equal(fires[0]), "got %s want %s", fires[0].UTC(), gapEnd)
		assert.Equal(t, "03:00", fires[0].In(ny).Format("15:04"))
		// The next day has a real 02:30 again.
		assert.Equal(t, "2026-03-09 02:30", fires[1].In(ny).Format("2006-01-02 15:04"))
		assert.Equal(t, "2026-03-10 02:30", fires[2].In(ny).Format("2006-01-02 15:04"))
	})

	t.Run("TRIG-016 two times inside the gap collapse into one fire", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "CRON_TZ=America/New_York 0,30 2 * * *", beforeGapDay, 2)
		assert.Equal(t, "2026-03-08 03:00", fires[0].In(ny).Format("2006-01-02 15:04"))
		assert.Equal(t, "2026-03-09 02:00", fires[1].In(ny).Format("2006-01-02 15:04"))
	})

	t.Run("TRIG-016 a gap time and the first real time after it fire once, not twice", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "CRON_TZ=America/New_York 0 2-4 * * *", beforeGapDay, 4)
		assert.Equal(t, "2026-03-08 03:00", fires[0].In(ny).Format("2006-01-02 15:04"))
		assert.Equal(t, "2026-03-08 04:00", fires[1].In(ny).Format("2006-01-02 15:04"))
		assert.Equal(t, "2026-03-09 02:00", fires[2].In(ny).Format("2006-01-02 15:04"))
		assert.Equal(t, "2026-03-09 03:00", fires[3].In(ny).Format("2006-01-02 15:04"))
	})

	t.Run("TRIG-016 asking again from the shifted fire does not repeat it", func(t *testing.T) {
		t.Parallel()
		schedule, err := newTrigDSTParser().Parse("CRON_TZ=America/New_York 30 2 * * *")
		require.NoError(t, err)
		gapEnd := time.Date(2026, time.March, 8, 7, 0, 0, 0, time.UTC)
		next := schedule.Next(gapEnd)
		assert.Equal(t, "2026-03-09 02:30", next.In(ny).Format("2006-01-02 15:04"))
	})

	t.Run("TRIG-016 the leader arms the next fire by the same rule", func(t *testing.T) {
		t.Parallel()
		s := &mockCronStore{
			listCronJobsFn: func(context.Context) ([]domain.Job, error) {
				return []domain.Job{{ID: "job-gap", ProjectID: "proj-1", Cron: "30 2 * * *", Timezone: "America/New_York"}}, nil
			},
		}
		cs := NewCronScheduler(s, &mockQueue{}, nil)
		setClock(cs, beforeGapDay)
		fireDue(t, cs)

		row, ok := s.schedule("job-gap")
		require.True(t, ok)
		assert.Equal(t, "2026-03-08 03:00", row.next.In(ny).Format("2006-01-02 15:04"))
	})
}

func TestTRIG017_FallBackAmbiguousHour(t *testing.T) {
	t.Parallel()
	ny := trigMustLoad(t, "America/New_York")
	beforeFallBack := time.Date(2026, time.October, 31, 12, 0, 0, 0, ny)

	t.Run("TRIG-017 daily 01:30 on the fall-back day fires exactly once, at the first occurrence", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "CRON_TZ=America/New_York 30 1 * * *", beforeFallBack, 3)
		first := time.Date(2026, time.November, 1, 5, 30, 0, 0, time.UTC) // 01:30 EDT
		assert.True(t, first.Equal(fires[0]), "got %s want %s", fires[0].UTC(), first)
		// The second 01:30 (EST, 06:30 UTC) is not a fire; the next fire is the next day.
		assert.Equal(t, "2026-11-02 01:30", fires[1].In(ny).Format("2006-01-02 15:04"))
		assert.Equal(t, "2026-11-03 01:30", fires[2].In(ny).Format("2006-01-02 15:04"))
	})

	t.Run("TRIG-017 asking from inside the repeated hour does not fire its second pass", func(t *testing.T) {
		t.Parallel()
		schedule, err := newTrigDSTParser().Parse("CRON_TZ=America/New_York 30 1 * * *")
		require.NoError(t, err)
		secondPass := time.Date(2026, time.November, 1, 6, 10, 0, 0, time.UTC) // 01:10 EST
		next := schedule.Next(secondPass)
		assert.Equal(t, "2026-11-02 01:30", next.In(ny).Format("2006-01-02 15:04"))

		afterFirstFire := time.Date(2026, time.November, 1, 5, 31, 0, 0, time.UTC)
		next = schedule.Next(afterFirstFire)
		assert.Equal(t, "2026-11-02 01:30", next.In(ny).Format("2006-01-02 15:04"))
	})

	t.Run("TRIG-017 a time just after the repeated hour is unaffected", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "CRON_TZ=America/New_York 30 2 * * *", beforeFallBack, 2)
		assert.Equal(t, "2026-11-01 02:30", fires[0].In(ny).Format("2006-01-02 15:04"))
		assert.Equal(t, "2026-11-02 02:30", fires[1].In(ny).Format("2006-01-02 15:04"))
	})

	t.Run("TRIG-017 several fixed times in the repeated hour each fire once", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "CRON_TZ=America/New_York 0,30 1 * * *", beforeFallBack, 4)
		got := make([]string, len(fires))
		for i, f := range fires {
			got[i] = f.In(ny).Format("2006-01-02 15:04")
		}
		assert.Equal(t, []string{"2026-11-01 01:00", "2026-11-01 01:30", "2026-11-02 01:00", "2026-11-02 01:30"}, got)
		assert.Len(t, trigUniqueInstants(fires), 4)
	})

	t.Run("TRIG-017 the leader fires the ambiguous time once", func(t *testing.T) {
		t.Parallel()
		s := &mockCronStore{
			listCronJobsFn: func(context.Context) ([]domain.Job, error) {
				return []domain.Job{{ID: "job-fallback", ProjectID: "proj-1", Cron: "30 1 * * *", Timezone: "America/New_York"}}, nil
			},
		}
		sink := &trigRunSink{}
		cs := NewCronScheduler(s, sink.queue(), nil)
		setClock(cs, beforeFallBack)
		fireDue(t, cs)

		row, ok := s.schedule("job-fallback")
		require.True(t, ok)
		assert.Equal(t, "2026-11-01 01:30", row.next.In(ny).Format("2006-01-02 15:04"))

		setClock(cs, row.next)
		fireDue(t, cs)
		require.Equal(t, 1, sink.count())
		row, ok = s.schedule("job-fallback")
		require.True(t, ok)
		assert.Equal(t, "2026-11-02 01:30", row.next.In(ny).Format("2006-01-02 15:04"))
	})
}

// On the American fall-back day the time package picks the first pass of the repeated hour by itself. In these
// zones it picks the second one.
func TestTRIG144_FallBackOutsideAmerica(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		zone, cron string
		from       time.Time
		first      time.Time // of the two instants that show the local time
		nextDay    string
	}{
		{
			zone: "Europe/Berlin", cron: "30 2 * * *", from: time.Date(2026, time.October, 24, 12, 0, 0, 0, time.UTC),
			first: time.Date(2026, time.October, 25, 0, 30, 0, 0, time.UTC), nextDay: "2026-10-26 02:30",
		},
		{
			zone: "Europe/London", cron: "30 1 * * *", from: time.Date(2026, time.October, 24, 12, 0, 0, 0, time.UTC),
			first: time.Date(2026, time.October, 25, 0, 30, 0, 0, time.UTC), nextDay: "2026-10-26 01:30",
		},
		{
			zone: "Australia/Sydney", cron: "30 2 * * *", from: time.Date(2026, time.April, 4, 2, 0, 0, 0, time.UTC),
			first: time.Date(2026, time.April, 4, 15, 30, 0, 0, time.UTC), nextDay: "2026-04-06 02:30",
		},
	} {
		t.Run("TRIG-017 DUR-097 "+tc.zone, func(t *testing.T) {
			t.Parallel()
			loc := trigMustLoad(t, tc.zone)
			spec := "CRON_TZ=" + tc.zone + " " + tc.cron

			fires := trigNextFires(t, spec, tc.from, 2)
			assert.Equal(t, tc.first, fires[0].UTC(), "the first pass of the repeated hour")
			assert.Equal(t, tc.nextDay, fires[1].In(loc).Format("2006-01-02 15:04"))

			schedule, err := newTrigDSTParser().Parse(spec)
			require.NoError(t, err)
			between := schedule.Next(tc.first.Add(40 * time.Minute)) // the second pass has begun
			assert.Equal(t, tc.nextDay, between.In(loc).Format("2006-01-02 15:04"), "the second pass does not fire")

			s := &mockCronStore{listCronJobsFn: func(context.Context) ([]domain.Job, error) {
				return []domain.Job{{ID: "job", ProjectID: "proj-1", Cron: tc.cron, Timezone: tc.zone}}, nil
			}}
			sink := &trigRunSink{}
			cs := NewCronScheduler(s, sink.queue(), nil)
			setClock(cs, tc.from)
			fireDue(t, cs)
			for _, now := range []time.Time{tc.first, tc.first.Add(time.Hour)} {
				setClock(cs, now)
				fireDue(t, cs)
				assert.Equal(t, 1, sink.count(), "the leader fires the first pass only")
			}
		})
	}
}

func trigUniqueInstants(times []time.Time) map[int64]struct{} {
	out := make(map[int64]struct{}, len(times))
	for _, ts := range times {
		out[ts.Unix()] = struct{}{}
	}
	return out
}

func TestTRIG018_HourlyAcrossDST(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		from time.Time
	}{
		{name: "spring forward", from: time.Date(2026, time.March, 7, 20, 0, 0, 0, time.UTC)},
		{name: "fall back", from: time.Date(2026, time.October, 31, 20, 0, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		t.Run("TRIG-018 hourly across "+tc.name+" has no missing or duplicate hour in UTC", func(t *testing.T) {
			t.Parallel()
			fires := trigNextFires(t, "CRON_TZ=America/New_York 0 * * * *", tc.from, 48)
			for i := 1; i < len(fires); i++ {
				assert.Equal(t, time.Hour, fires[i].Sub(fires[i-1]),
					"gap between fire %d (%s) and fire %d (%s)", i-1, fires[i-1].UTC(), i, fires[i].UTC())
			}
			assert.Len(t, trigUniqueInstants(fires), len(fires))
		})
	}

	t.Run("TRIG-018 a fifteen minute cadence keeps its UTC spacing across both transitions", func(t *testing.T) {
		t.Parallel()
		for _, from := range []time.Time{
			time.Date(2026, time.March, 8, 5, 0, 0, 0, time.UTC),
			time.Date(2026, time.November, 1, 4, 0, 0, 0, time.UTC),
		} {
			fires := trigNextFires(t, "CRON_TZ=America/New_York */15 * * * *", from, 32)
			for i := 1; i < len(fires); i++ {
				assert.Equal(t, 15*time.Minute, fires[i].Sub(fires[i-1]))
			}
		}
	})
}

func TestTRIG019_OddOffsetsAndRuleChanges(t *testing.T) {
	t.Parallel()
	from := time.Date(2026, time.March, 7, 12, 0, 0, 0, time.UTC)

	t.Run("TRIG-019 a half-hour offset zone fires at the right local time", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "CRON_TZ=Asia/Kolkata 30 9 * * *", from, 2)
		assert.Equal(t, time.Date(2026, time.March, 8, 4, 0, 0, 0, time.UTC), fires[0].UTC())
		assert.Equal(t, time.Date(2026, time.March, 9, 4, 0, 0, 0, time.UTC), fires[1].UTC())
	})

	t.Run("TRIG-019 a 45-minute offset zone fires at the right local time", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "CRON_TZ=Asia/Kathmandu 45 9 * * *", from, 2)
		assert.Equal(t, time.Date(2026, time.March, 8, 4, 0, 0, 0, time.UTC), fires[0].UTC())
		assert.Equal(t, time.Date(2026, time.March, 9, 4, 0, 0, 0, time.UTC), fires[1].UTC())
	})

	t.Run("TRIG-019 a half-hour offset zone with daylight saving keeps 09:00 local across the change", func(t *testing.T) {
		t.Parallel()
		adelaide := trigMustLoad(t, "Australia/Adelaide")
		// DST ends on 2026-04-05 (03:00 ACDT back to 02:00 ACST).
		fires := trigNextFires(t, "CRON_TZ=Australia/Adelaide 0 9 * * *", time.Date(2026, time.April, 3, 12, 0, 0, 0, time.UTC), 3)
		assert.Equal(t, time.Date(2026, time.April, 3, 22, 30, 0, 0, time.UTC), fires[0].UTC()) // 09:00 ACDT on Apr 4, +10:30
		assert.Equal(t, time.Date(2026, time.April, 4, 23, 30, 0, 0, time.UTC), fires[1].UTC()) // 09:00 ACST on Apr 5, +9:30
		assert.Equal(t, time.Date(2026, time.April, 5, 23, 30, 0, 0, time.UTC), fires[2].UTC()) // 09:00 ACST on Apr 6
		for _, f := range fires {
			assert.Equal(t, 9, f.In(adelaide).Hour())
		}
	})

	t.Run("TRIG-019 a 30 minute daylight saving shift keeps 09:00 local", func(t *testing.T) {
		t.Parallel()
		lordHowe := trigMustLoad(t, "Australia/Lord_Howe")
		// Lord Howe moves its clocks by 30 minutes on 2026-04-05 at 02:00.
		fires := trigNextFires(t, "CRON_TZ=Australia/Lord_Howe 0 9 * * *", time.Date(2026, time.April, 4, 12, 0, 0, 0, time.UTC), 3)
		for i, f := range fires {
			assert.Equal(t, 9, f.In(lordHowe).Hour(), "fire %d at %s", i, f.In(lordHowe))
			assert.Equal(t, 0, f.In(lordHowe).Minute())
		}
		assert.Equal(t, 5, fires[0].In(lordHowe).Day())
		assert.Equal(t, 6, fires[1].In(lordHowe).Day())
	})

	t.Run("TRIG-019 a zone that dropped daylight saving by law follows the runtime tz database", func(t *testing.T) {
		t.Parallel()
		// Brazil abolished daylight saving in 2019: 09:00 São Paulo was 11:00 UTC
		// in the 2019 southern summer and is 12:00 UTC ever since.
		summer2019 := trigNextFires(t, "CRON_TZ=America/Sao_Paulo 0 9 * * *", time.Date(2019, time.January, 14, 0, 0, 0, 0, time.UTC), 1)
		assert.Equal(t, 11, summer2019[0].UTC().Hour())
		summer2020 := trigNextFires(t, "CRON_TZ=America/Sao_Paulo 0 9 * * *", time.Date(2020, time.January, 14, 0, 0, 0, 0, time.UTC), 1)
		assert.Equal(t, 12, summer2020[0].UTC().Hour())
		// A midnight schedule: 00:00 did not exist on the 2018-11-04 gap day and
		// shifts to the first valid minute, 01:00.
		saoPaulo := trigMustLoad(t, "America/Sao_Paulo")
		gapDay := trigNextFires(t, "CRON_TZ=America/Sao_Paulo 0 0 * * *", time.Date(2018, time.November, 3, 12, 0, 0, 0, saoPaulo), 1)
		assert.Equal(t, "2018-11-04 01:00", gapDay[0].In(saoPaulo).Format("2006-01-02 15:04"))
	})
}

func TestTRIG020_LeapDay(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-020 29 Feb fires on leap years only", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "0 0 29 2 *", time.Date(2023, time.March, 1, 0, 0, 0, 0, time.UTC), 3)
		assert.Equal(t, time.Date(2024, time.February, 29, 0, 0, 0, 0, time.UTC), fires[0])
		assert.Equal(t, time.Date(2028, time.February, 29, 0, 0, 0, 0, time.UTC), fires[1])
		assert.Equal(t, time.Date(2032, time.February, 29, 0, 0, 0, 0, time.UTC), fires[2])
	})

	t.Run("TRIG-020 the fire after a leap day skips the non-leap years", func(t *testing.T) {
		t.Parallel()
		schedule, err := newTrigDSTParser().Parse("0 0 29 2 *")
		require.NoError(t, err)
		next := schedule.Next(time.Date(2024, time.February, 29, 0, 0, 0, 0, time.UTC))
		assert.Equal(t, time.Date(2028, time.February, 29, 0, 0, 0, 0, time.UTC), next)
	})

	t.Run("TRIG-020 28 Feb and 1 Mar never stand in for a missing 29 Feb", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "0 0 29 2 *", time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC), 1)
		assert.Equal(t, 2028, fires[0].Year())
		assert.Equal(t, time.February, fires[0].Month())
		assert.Equal(t, 29, fires[0].Day())
	})

	t.Run("TRIG-020 29 Feb in a daylight saving zone fires at local midnight", func(t *testing.T) {
		t.Parallel()
		ny := trigMustLoad(t, "America/New_York")
		fires := trigNextFires(t, "CRON_TZ=America/New_York 0 0 29 2 *", time.Date(2024, time.March, 1, 0, 0, 0, 0, ny), 1)
		assert.Equal(t, "2028-02-29 00:00", fires[0].In(ny).Format("2006-01-02 15:04"))
	})
}

func TestTRIG021_MonthEnd(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-021 day 31 skips months without that day", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "0 0 31 * *", time.Date(2026, time.January, 31, 0, 0, 0, 0, time.UTC), 7)
		months := make([]time.Month, 0, len(fires))
		for _, f := range fires {
			assert.Equal(t, 31, f.Day())
			months = append(months, f.Month())
		}
		assert.Equal(t, []time.Month{
			time.March, time.May, time.July, time.August, time.October, time.December, time.January,
		}, months)
	})

	t.Run("TRIG-021 day 30 skips February in leap and non-leap years", func(t *testing.T) {
		t.Parallel()
		for _, year := range []int{2024, 2026} {
			fires := trigNextFires(t, "0 0 30 * *", time.Date(year, time.January, 30, 0, 0, 0, 0, time.UTC), 1)
			assert.Equal(t, time.March, fires[0].Month(), "year %d", year)
			assert.Equal(t, 30, fires[0].Day())
		}
	})

	t.Run("TRIG-021 a month-end range never lands on the wrong day", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "0 0 28-31 2 *", time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC), 1)
		assert.Equal(t, 28, fires[0].Day())
		assert.Equal(t, time.February, fires[0].Month())
	})

	t.Run("TRIG-021 day 31 in a daylight saving zone fires at local midnight", func(t *testing.T) {
		t.Parallel()
		ny := trigMustLoad(t, "America/New_York")
		fires := trigNextFires(t, "CRON_TZ=America/New_York 0 0 31 * *", time.Date(2026, time.February, 1, 0, 0, 0, 0, ny), 3)
		got := make([]string, len(fires))
		for i, f := range fires {
			got[i] = f.In(ny).Format("2006-01-02 15:04")
		}
		assert.Equal(t, []string{"2026-03-31 00:00", "2026-05-31 00:00", "2026-07-31 00:00"}, got)
	})
}

func TestTRIG022_YearAndCenturyBoundaries(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-022 the next fire crosses a year end", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "59 23 31 12 *", time.Date(2026, time.December, 31, 23, 58, 0, 0, time.UTC), 3)
		assert.Equal(t, time.Date(2026, time.December, 31, 23, 59, 0, 0, time.UTC), fires[0])
		assert.Equal(t, time.Date(2027, time.December, 31, 23, 59, 0, 0, time.UTC), fires[1])
		assert.Equal(t, time.Date(2028, time.December, 31, 23, 59, 0, 0, time.UTC), fires[2])
	})

	t.Run("TRIG-022 a daily schedule rolls over the new year", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "30 23 * * *", time.Date(2026, time.December, 31, 23, 30, 0, 0, time.UTC), 2)
		assert.Equal(t, time.Date(2027, time.January, 1, 23, 30, 0, 0, time.UTC), fires[0])
		assert.Equal(t, time.Date(2027, time.January, 2, 23, 30, 0, 0, time.UTC), fires[1])
	})

	t.Run("TRIG-022 a year-end fire in a daylight saving zone lands on local year end", func(t *testing.T) {
		t.Parallel()
		ny := trigMustLoad(t, "America/New_York")
		fires := trigNextFires(t, "CRON_TZ=America/New_York 59 23 31 12 *", time.Date(2026, time.December, 31, 23, 58, 0, 0, ny), 2)
		assert.Equal(t, "2026-12-31 23:59", fires[0].In(ny).Format("2006-01-02 15:04"))
		assert.Equal(t, "2027-12-31 23:59", fires[1].In(ny).Format("2006-01-02 15:04"))
	})

	t.Run("TRIG-022 the century boundary moves from 2099 to 2100", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "0 0 1 1 *", time.Date(2099, time.December, 31, 23, 59, 30, 0, time.UTC), 1)
		assert.Equal(t, time.Date(2100, time.January, 1, 0, 0, 0, 0, time.UTC), fires[0])
	})

	t.Run("TRIG-022 2100 is not a leap year", func(t *testing.T) {
		t.Parallel()
		fires := trigNextFires(t, "0 0 * * *", time.Date(2100, time.February, 27, 12, 0, 0, 0, time.UTC), 3)
		assert.Equal(t, time.Date(2100, time.February, 28, 0, 0, 0, 0, time.UTC), fires[0])
		assert.Equal(t, time.Date(2100, time.March, 1, 0, 0, 0, 0, time.UTC), fires[1])
		assert.Equal(t, time.Date(2100, time.March, 2, 0, 0, 0, 0, time.UTC), fires[2])
	})
}

func TestTrigDSTSchedule_NeverReturnsAnInstantNotAfterTheReference(t *testing.T) {
	t.Parallel()

	ny := trigMustLoad(t, "America/New_York")
	exprs := []string{
		"CRON_TZ=America/New_York 30 1 * * *",
		"CRON_TZ=America/New_York 30 2 * * *",
		"CRON_TZ=America/New_York 0,30 1-3 * * *",
		"CRON_TZ=America/New_York */20 0-4 * * *",
	}
	start := time.Date(2026, time.March, 7, 0, 0, 0, 0, time.UTC)
	for _, expr := range exprs {
		schedule, err := newTrigDSTParser().Parse(expr)
		require.NoError(t, err)
		// Step by 7 minutes for 9 days across the spring-forward change, and the
		// same across fall back, checking the result is always strictly later.
		for _, base := range []time.Time{start, time.Date(2026, time.October, 29, 0, 0, 0, 0, time.UTC)} {
			for step := range 9 * 24 * 60 / 7 {
				ref := base.Add(time.Duration(step*7) * time.Minute)
				next := schedule.Next(ref)
				require.True(t, next.After(ref), "%s: next %s not after %s", expr, next.In(ny), ref.In(ny))
				require.LessOrEqual(t, next.Sub(ref), 25*time.Hour, "%s: next %s too far from %s", expr, next.In(ny), ref.In(ny))
			}
		}
	}
}
