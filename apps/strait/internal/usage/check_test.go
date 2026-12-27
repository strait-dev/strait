package usage

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheck(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const limited = `{"projects":{"p1":{"runs_per_day":5}}}`

	t.Run("USE-029 the run at limit minus one and the run that reaches the limit are both allowed", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, limited, ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 3))
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.NoError(t, err, "used = limit minus one after this call")
		_, err = h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.NoError(t, err, "the run that reaches the limit is accepted")
		assert.EqualValues(t, 5, h.used(t, "p1", MeterRuns))
	})

	t.Run("USE-029 the limit comes from per-project config, so another project is unlimited", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, limited, ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p2", MeterRuns, 500))
		_, err := h.svc.Admit(ctx, nil, "p2", MeterRuns, 1)
		assert.NoError(t, err)
	})

	t.Run("USE-030 at the limit the next run is refused and nothing is recorded", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, limited, ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 5))
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.ErrorIs(t, err, ErrOverLimit)
		assert.EqualValues(t, 5, h.used(t, "p1", MeterRuns), "boundary rule: reaching the limit is allowed, one over is refused")
	})

	t.Run("USE-030 a call larger than what is left is refused whole", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"runs_per_day":1000}}`, ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 900))
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 101)
		require.ErrorIs(t, err, ErrOverLimit)
		_, err = h.svc.Admit(ctx, nil, "p1", MeterRuns, 100)
		require.NoError(t, err)
	})

	t.Run("USE-031 ErrOverLimit carries the limit, used amount, kind, and reset time", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, limited, ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 5))
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)

		var over *OverLimitError
		require.ErrorAs(t, err, &over)
		assert.Equal(t, "p1", over.ProjectID)
		assert.Equal(t, "runs_per_day", over.Kind)
		assert.Equal(t, MeterRuns, over.Meter)
		assert.EqualValues(t, 5, over.Limit)
		assert.EqualValues(t, 5, over.Used)
		assert.Equal(t, time.Date(2026, time.December, 11, 0, 0, 0, 0, time.UTC), over.ResetAt)
		assert.Equal(t, CodeLimitExceeded, over.Code())
		assert.Contains(t, err.Error(), "runs_per_day")
	})

	t.Run("USE-031 when both periods are breached the later reset is reported", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"runs_per_day":2,"runs_per_month":2}}`, ModeEnforce)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 2))
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		var over *OverLimitError
		require.ErrorAs(t, err, &over)
		assert.Equal(t, "runs_per_month", over.Kind)
		assert.Equal(t, time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC), over.ResetAt)
	})

	t.Run("USE-032 a down usage store returns a degraded error that wraps the cause", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, limited, ModeEnforce)
		cause := errors.New("connection refused")
		h.store.FailWith(cause)
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.ErrorIs(t, err, ErrServiceDegraded)
		require.ErrorIs(t, err, cause)
		var deg *DegradedError
		require.ErrorAs(t, err, &deg)
		assert.Equal(t, CodeServiceDegraded, deg.Code())
		assert.NotErrorIs(t, err, ErrOverLimit)
	})

	t.Run("USE-035 a hard limit fails closed on a lock or count failure and a warn limit fails open", func(t *testing.T) {
		t.Parallel()
		enforce := newHarness(t, limited, ModeEnforce)
		enforce.store.FailWith(errors.New("db down"))
		_, err := enforce.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.ErrorIs(t, err, ErrServiceDegraded)
		require.ErrorIs(t, enforce.svc.Check(ctx, "p1", MeterRuns), ErrServiceDegraded)

		warn := newHarness(t, limited, ModeWarn)
		warn.store.FailWith(errors.New("db down"))
		require.NoError(t, warn.svc.Check(ctx, "p1", MeterRuns))
	})

	t.Run("USE-035 meters keep writing when the check is skipped for a project with no limit", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, limited, ModeEnforce)
		_, err := h.svc.Admit(ctx, nil, "unlimited-project", MeterRuns, 1)
		require.NoError(t, err)
		h.store.FailAddWith(errors.New("write failed"))
		_, err = h.svc.Admit(ctx, nil, "unlimited-project", MeterRuns, 1)
		require.ErrorIs(t, err, ErrServiceDegraded, "a failed meter write is an error so the caller rolls back")
	})

	t.Run("USE-039 warn mode lets the call through and reports the breach", func(t *testing.T) {
		t.Parallel()
		var breaches []*OverLimitError
		h := newHarness(t, limited, ModeWarn, func(o *Options) {
			o.OnBreach = func(b *OverLimitError) { breaches = append(breaches, b) }
		})
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 5))
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.NoError(t, err)
		assert.EqualValues(t, 6, h.used(t, "p1", MeterRuns))
		require.Len(t, breaches, 1)
		assert.Equal(t, "runs_per_day", breaches[0].Kind)
		require.NoError(t, h.svc.Check(ctx, "p1", MeterRuns))
		assert.Len(t, breaches, 2)
	})

	t.Run("USE-039 disabled mode skips the check but still records the meter", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, limited, ModeDisabled)
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 5))
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.NoError(t, err)
		require.NoError(t, h.svc.Check(ctx, "p1", MeterRuns))
		assert.EqualValues(t, 6, h.used(t, "p1", MeterRuns))
	})

	t.Run("USE-039 an unknown mode fails to build the service", func(t *testing.T) {
		t.Parallel()
		_, err := New(Options{Store: NewMemoryStore(), Mode: Mode("loud")})
		var cfgErr *ConfigError
		require.ErrorAs(t, err, &cfgErr)
		assert.Equal(t, "USAGE_ENFORCEMENT", cfgErr.Field)
	})
}

func TestCheckCache(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const limited = `{"default":{"runs_per_day":10}}`

	newCached := func(t *testing.T) (*harness, *Counts, *time.Time) {
		t.Helper()
		clk := fixedNow
		cache := NewMemoryCache(func() time.Time { return clk })
		counts := NewCounts(cache, time.Minute)
		h := newHarness(t, limited, ModeEnforce, func(o *Options) { o.Counts = counts })
		return h, counts, &clk
	}

	t.Run("USE-115 a hit serves the cached count and a miss loads once for many callers", func(t *testing.T) {
		t.Parallel()
		_, counts, _ := newCached(t)
		w := WindowAt(PeriodDay, fixedNow)
		var loads atomic.Int32
		release := make(chan struct{})
		load := func(context.Context) (int64, error) {
			loads.Add(1)
			<-release
			return 4, nil
		}

		results := make(chan int64, 8)
		for range 8 {
			go func() {
				v, err := counts.Used(ctx, "p1", MeterRuns, w, load)
				if err != nil {
					v = -1
				}
				results <- v
			}()
		}
		time.Sleep(50 * time.Millisecond)
		close(release)
		for range 8 {
			assert.EqualValues(t, 4, <-results)
		}
		assert.EqualValues(t, 1, loads.Load(), "singleflight: one lookup for many callers")

		v, err := counts.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) {
			return 0, errors.New("must not load on a hit")
		})
		require.NoError(t, err)
		assert.EqualValues(t, 4, v)
	})

	t.Run("USE-115 an entry expires after its ttl", func(t *testing.T) {
		t.Parallel()
		now := fixedNow
		cache := NewMemoryCache(func() time.Time { return now })
		require.NoError(t, cache.Set(ctx, "k", 3, time.Minute))
		_, ok, err := cache.Get(ctx, "k")
		require.NoError(t, err)
		assert.True(t, ok)
		now = now.Add(time.Minute)
		_, ok, err = cache.Get(ctx, "k")
		require.NoError(t, err)
		assert.False(t, ok)
	})

	t.Run("USE-115 Applied moves a cached count and a missing key stays missing", func(t *testing.T) {
		t.Parallel()
		_, counts, _ := newCached(t)
		w := WindowAt(PeriodDay, fixedNow)
		counts.Applied(ctx, "p1", MeterRuns, 1, fixedNow)
		v, err := counts.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) { return 7, nil })
		require.NoError(t, err)
		assert.EqualValues(t, 7, v, "an Applied before any fill must not create a partial count")

		counts.Applied(ctx, "p1", MeterRuns, 2, fixedNow)
		v, err = counts.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) { return 0, errors.New("no load") })
		require.NoError(t, err)
		assert.EqualValues(t, 9, v)
	})

	t.Run("USE-115 a fill that started before a write is not stored", func(t *testing.T) {
		t.Parallel()
		_, counts, _ := newCached(t)
		w := WindowAt(PeriodDay, fixedNow)
		started := make(chan struct{})
		release := make(chan struct{})
		done := make(chan int64, 1)
		go func() {
			v, _ := counts.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) {
				close(started)
				<-release
				return 1, nil // read before the write below committed
			})
			done <- v
		}()
		<-started
		counts.Applied(ctx, "p1", MeterRuns, 1, fixedNow)
		close(release)
		<-done

		v, err := counts.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) { return 2, nil })
		require.NoError(t, err)
		assert.EqualValues(t, 2, v, "the stale fill was rejected, so this read reloads")
	})

	t.Run("USE-115 Invalidate drops the cached windows", func(t *testing.T) {
		t.Parallel()
		_, counts, _ := newCached(t)
		w := WindowAt(PeriodDay, fixedNow)
		require.NoError(t, counts.Set(ctx, "p1", MeterRuns, w, 3))
		require.NoError(t, counts.Invalidate(ctx, "p1", MeterRuns, fixedNow))
		v, err := counts.Used(ctx, "p1", MeterRuns, w, func(context.Context) (int64, error) { return 5, nil })
		require.NoError(t, err)
		assert.EqualValues(t, 5, v)
	})

	t.Run("USE-115 Check reads through the cache and Receipt.Applied keeps it current", func(t *testing.T) {
		t.Parallel()
		h, _, _ := newCached(t)
		for i := range 10 {
			require.NoError(t, h.svc.Check(ctx, "p1", MeterRuns), "iteration %d warms the cache", i)
			rec, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
			require.NoError(t, err, strconv.Itoa(i))
			rec.Applied(ctx)
		}
		err := h.svc.Check(ctx, "p1", MeterRuns)
		require.ErrorIs(t, err, ErrOverLimit)
	})

	t.Run("USE-Q12 Reconcile repairs a cache that drifted from the store", func(t *testing.T) {
		t.Parallel()
		h, counts, _ := newCached(t)
		w := WindowAt(PeriodDay, fixedNow)
		require.NoError(t, counts.Set(ctx, "p1", MeterRuns, w, 0)) // drifted: the store holds 10
		require.NoError(t, h.svc.Record(ctx, nil, "p1", MeterRuns, 10))
		require.NoError(t, h.svc.Check(ctx, "p1", MeterRuns), "the drifted cache hides the limit")

		require.NoError(t, h.svc.Reconcile(ctx, []string{"p1"}))
		require.ErrorIs(t, h.svc.Check(ctx, "p1", MeterRuns), ErrOverLimit)
	})
}

func TestCheckGrid(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	type cell struct {
		state  string
		used   int64
		wantOK bool
	}
	cells := []cell{
		{state: "no config", used: 0, wantOK: true},
		{state: "under", used: 4, wantOK: true},
		{state: "at", used: 5, wantOK: false},
		{state: "over", used: 6, wantOK: false},
	}
	periods := []struct {
		name string
		at   time.Time
	}{
		{"start", time.Date(2026, time.December, 10, 0, 0, 0, 0, time.UTC)},
		{"middle", time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)},
		{"last second", time.Date(2026, time.December, 10, 23, 59, 59, 0, time.UTC)},
	}

	for _, meter := range Meters() {
		for _, c := range cells {
			// Config refuses a limit on any other meter, so those are only ever recorded.
			if meter != MeterRuns && c.state != "no config" {
				continue
			}
			for _, p := range periods {
				name := fmt.Sprintf("USE-120 %s %s %s", meter, c.state, p.name)
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					cfg := ""
					if c.state != "no config" {
						cfg = fmt.Sprintf(`{"default":{%q:5}}`, string(MeterLimitKey(meter, PeriodDay)))
					}
					h := newHarness(t, cfg, ModeEnforce)
					h.clock.t = p.at
					if c.used > 0 {
						require.NoError(t, h.svc.Record(ctx, nil, "p1", meter, c.used))
					}
					_, err := h.svc.Admit(ctx, nil, "p1", meter, 1)
					if c.wantOK {
						require.NoError(t, err)
						return
					}
					var over *OverLimitError
					require.ErrorAs(t, err, &over)
					assert.Equal(t, meter, over.Meter)
					assert.EqualValues(t, 5, over.Limit)
					assert.Equal(t, time.Date(2026, time.December, 11, 0, 0, 0, 0, time.UTC), over.ResetAt)
				})
			}
		}
	}

	t.Run("USE-120 the day limit resets at UTC midnight and the month limit at the month start", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"runs_per_day":1,"runs_per_month":2}}`, ModeEnforce)
		h.clock.t = time.Date(2026, time.December, 31, 23, 59, 59, 0, time.UTC)
		_, err := h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.NoError(t, err)
		_, err = h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.ErrorIs(t, err, ErrOverLimit, "the day is used up")

		h.clock.t = time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)
		_, err = h.svc.Admit(ctx, nil, "p1", MeterRuns, 1)
		require.NoError(t, err, "a new day and a new month start at zero")
	})
}
