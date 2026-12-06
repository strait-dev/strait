//go:build integration

package usage_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/testutil"
	"strait/internal/usage"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testDB *testutil.TestDB

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	testDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "usage")
	if err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	code := m.Run()
	testDB.Cleanup(ctx)
	os.Exit(code)
}

func newProject() string { return testutil.ID("proj-" + uuid.NewString()) }

func newService(t *testing.T, limits string, now func() time.Time) *usage.Service {
	t.Helper()
	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{
		Store:  usage.PGStore{},
		DB:     testDB.Pool,
		Limits: parsed,
		Now:    now,
	})
	require.NoError(t, err)
	return svc
}

func inTx(t *testing.T, fn func(tx pgx.Tx) error) error {
	t.Helper()
	ctx := context.WithoutCancel(t.Context())
	tx, err := testDB.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	if err := fn(tx); err != nil {
		if rbErr := tx.Rollback(ctx); rbErr != nil {
			return errors.Join(err, rbErr)
		}
		return err
	}
	return tx.Commit(ctx)
}

func usedTotal(t *testing.T, pool *pgxpool.Pool, project string, meter usage.Meter) int64 {
	t.Helper()
	var n int64
	require.NoError(t, pool.QueryRow(t.Context(),
		`SELECT COALESCE(SUM(amount),0) FROM usage_daily WHERE project_id=$1 AND meter=$2`, project, string(meter)).Scan(&n))
	return n
}

func TestRecordIntegration(t *testing.T) {
	ctx := t.Context()

	t.Run("USE-007 USE-117 the meter rolls back with the run row when the insert fails", func(t *testing.T) {
		project := newProject()
		svc := newService(t, "", nil)
		runErr := errors.New("run insert failed")
		err := inTx(t, func(tx pgx.Tx) error {
			if _, err := svc.AdmitRun(ctx, tx, usage.RunMeta{ProjectID: project, Kind: usage.RunKindJob, Attempt: 1}); err != nil {
				return err
			}
			return runErr // the run row failed to commit
		})
		require.ErrorIs(t, err, runErr)
		assert.EqualValues(t, 0, usedTotal(t, testDB.Pool, project, usage.MeterRuns), "no counted run without a run")

		var rows int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM usage_daily WHERE project_id=$1`, project).Scan(&rows))
		assert.Zero(t, rows, "no partial rows")
	})

	t.Run("USE-117 a meter write after the limit check rolls back with the caller", func(t *testing.T) {
		project := newProject()
		svc := newService(t, `{"default":{"runs_per_day":5}}`, nil)
		err := inTx(t, func(tx pgx.Tx) error {
			if _, err := svc.Admit(ctx, tx, project, usage.MeterRuns, 1); err != nil {
				return err
			}
			if err := svc.Record(ctx, tx, project, usage.MeterComputeCost, 10); err != nil {
				return err
			}
			return errors.New("later step failed")
		})
		require.Error(t, err)
		assert.EqualValues(t, 0, usedTotal(t, testDB.Pool, project, usage.MeterRuns))
		assert.EqualValues(t, 0, usedTotal(t, testDB.Pool, project, usage.MeterComputeCost))
	})

	t.Run("USE-006 an idempotent repeat in a second transaction adds nothing", func(t *testing.T) {
		project := newProject()
		svc := newService(t, "", nil)
		require.NoError(t, inTx(t, func(tx pgx.Tx) error {
			_, err := svc.AdmitRun(ctx, tx, usage.RunMeta{ProjectID: project, Kind: usage.RunKindJob, Attempt: 1})
			return err
		}))
		require.NoError(t, inTx(t, func(tx pgx.Tx) error {
			_, err := svc.AdmitRun(ctx, tx, usage.RunMeta{ProjectID: project, Kind: usage.RunKindJob, Attempt: 1, Repeat: true})
			return err
		}))
		assert.EqualValues(t, 1, usedTotal(t, testDB.Pool, project, usage.MeterRuns))
	})

	t.Run("USE-016 records across midnight and a month end keep one row per day and meter", func(t *testing.T) {
		project := newProject()
		clk := time.Date(2026, time.January, 31, 23, 59, 59, 0, time.UTC)
		svc := newService(t, "", func() time.Time { return clk })
		for _, at := range []time.Time{
			clk, clk.Add(-time.Hour),
			time.Date(2026, time.February, 1, 0, 0, 0, 0, time.UTC),
			time.Date(2026, time.February, 1, 9, 0, 0, 0, time.UTC),
		} {
			clk = at
			require.NoError(t, svc.Record(ctx, testDB.Pool, project, usage.MeterRuns, 1))
		}

		report, err := svc.Report(ctx, project, time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		require.Len(t, report.Daily, 2)
		assert.EqualValues(t, 2, report.Daily[0].Amount)
		assert.EqualValues(t, 2, report.Daily[1].Amount)
		assert.Equal(t, time.Date(2026, time.January, 31, 0, 0, 0, 0, time.UTC), report.Daily[0].Day)
		assert.Equal(t, time.Date(2026, time.February, 1, 0, 0, 0, 0, time.UTC), report.Daily[1].Day)
	})

	t.Run("USE-017 one hundred records at the same time lose no update", func(t *testing.T) {
		project := newProject()
		svc := newService(t, "", nil)
		var wg sync.WaitGroup
		for range 100 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				assert.NoError(t, svc.Record(ctx, testDB.Pool, project, usage.MeterTokenCost, 3))
			}()
		}
		wg.Wait()
		assert.EqualValues(t, 300, usedTotal(t, testDB.Pool, project, usage.MeterTokenCost))
	})

	t.Run("USE-019 a record for project A leaves project B unchanged in Postgres", func(t *testing.T) {
		a, b := newProject(), newProject()
		svc := newService(t, "", nil)
		require.NoError(t, svc.Record(ctx, testDB.Pool, a, usage.MeterRuns, 7))
		assert.EqualValues(t, 7, usedTotal(t, testDB.Pool, a, usage.MeterRuns))
		assert.EqualValues(t, 0, usedTotal(t, testDB.Pool, b, usage.MeterRuns))
		report, err := svc.Report(ctx, b, time.Now().AddDate(0, 0, -1), time.Now().AddDate(0, 0, 2))
		require.NoError(t, err)
		assert.Empty(t, report.Daily)
	})

	t.Run("USE-001 the usage_daily constraints refuse an unknown meter and a negative amount", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO usage_daily (project_id, day, meter, amount) VALUES ($1, CURRENT_DATE, 'bandwidth', 1)`, newProject())
		require.Error(t, err)
		_, err = testDB.Pool.Exec(ctx, `INSERT INTO usage_daily (project_id, day, meter, amount) VALUES ($1, CURRENT_DATE, 'runs', -1)`, newProject())
		require.Error(t, err)
	})
}

func TestCheckIntegration(t *testing.T) {
	ctx := t.Context()

	t.Run("USE-036 two runs at once with one run left admit exactly one and never pass the limit", func(t *testing.T) {
		for round := range 10 {
			project := newProject()
			svc := newService(t, `{"default":{"runs_per_day":5}}`, nil)
			require.NoError(t, svc.Record(ctx, testDB.Pool, project, usage.MeterRuns, 4))

			var allowed, refused atomic.Int32
			var wg sync.WaitGroup
			for range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					err := inTx(t, func(tx pgx.Tx) error {
						_, err := svc.AdmitRun(ctx, tx, usage.RunMeta{ProjectID: project, Kind: usage.RunKindJob, Attempt: 1})
						return err
					})
					switch {
					case err == nil:
						allowed.Add(1)
					case errors.Is(err, usage.ErrOverLimit):
						refused.Add(1)
					default:
						assert.NoError(t, err)
					}
				}()
			}
			wg.Wait()
			assert.EqualValues(t, 1, allowed.Load(), "round %d", round)
			assert.EqualValues(t, 1, refused.Load(), "round %d", round)
			assert.EqualValues(t, 5, usedTotal(t, testDB.Pool, project, usage.MeterRuns), "usage never above the limit")
		}
	})

	t.Run("USE-036 a burst of many callers never passes the limit", func(t *testing.T) {
		project := newProject()
		svc := newService(t, `{"default":{"runs_per_month":20}}`, nil)
		var wg sync.WaitGroup
		for range 60 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = inTx(t, func(tx pgx.Tx) error {
					_, err := svc.AdmitRun(ctx, tx, usage.RunMeta{ProjectID: project, Kind: usage.RunKindJob, Attempt: 1})
					return err
				})
			}()
		}
		wg.Wait()
		assert.EqualValues(t, 20, usedTotal(t, testDB.Pool, project, usage.MeterRuns))
	})

	t.Run("USE-032 a closed pool maps to a degraded error", func(t *testing.T) {
		pool, err := pgxpool.New(ctx, testDB.ConnStr)
		require.NoError(t, err)
		parsed, err := usage.ParseLimits(`{"default":{"runs_per_day":5}}`)
		require.NoError(t, err)
		svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool, Limits: parsed})
		require.NoError(t, err)
		pool.Close()
		_, err = svc.Admit(ctx, pool, newProject(), usage.MeterRuns, 1)
		require.ErrorIs(t, err, usage.ErrServiceDegraded)
	})
}

func TestResourceLimitsIntegration(t *testing.T) {
	ctx := t.Context()
	table := "usage_it_envs_" + fmt.Sprint(time.Now().UnixNano())
	_, err := testDB.Pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (project_id TEXT NOT NULL, name TEXT NOT NULL)`, table))
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = testDB.Pool.Exec(context.Background(), `DROP TABLE `+table) })

	create := func(svc *usage.Service, project, name string) error {
		return inTx(t, func(tx pgx.Tx) error {
			count := func(ctx context.Context) (int64, error) {
				var n int64
				err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE project_id = $1`, table), project).Scan(&n)
				return n, err
			}
			if err := svc.AdmitResource(ctx, tx, project, usage.LimitEnvironments, count); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (project_id, name) VALUES ($1, $2)`, table), project, name)
			return err
		})
	}

	t.Run("USE-043 two creates at once at limit minus one let exactly one succeed", func(t *testing.T) {
		for round := range 10 {
			project := newProject()
			svc := newService(t, `{"default":{"environments":3}}`, nil)
			require.NoError(t, create(svc, project, "a"))
			require.NoError(t, create(svc, project, "b"))

			var ok, over atomic.Int32
			var wg sync.WaitGroup
			for i := range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					switch err := create(svc, project, fmt.Sprintf("c%d", i)); {
					case err == nil:
						ok.Add(1)
					case errors.Is(err, usage.ErrOverLimit):
						over.Add(1)
					default:
						assert.NoError(t, err)
					}
				}()
			}
			wg.Wait()
			assert.EqualValues(t, 1, ok.Load(), "round %d", round)
			assert.EqualValues(t, 1, over.Load(), "round %d", round)
			var rows int
			require.NoError(t, testDB.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE project_id=$1`, table), project).Scan(&rows))
			assert.Equal(t, 3, rows)
		}
	})

	t.Run("USE-124 USE-125 at and over the limit new creates are refused and rows stay", func(t *testing.T) {
		project := newProject()
		high := newService(t, `{"default":{"environments":5}}`, nil)
		for i := range 4 {
			require.NoError(t, create(high, project, fmt.Sprint(i)))
		}
		low := newService(t, `{"default":{"environments":2}}`, nil) // limit lowered below usage
		err := create(low, project, "x")
		var over *usage.OverLimitError
		require.ErrorAs(t, err, &over)
		assert.EqualValues(t, 2, over.Limit)
		assert.EqualValues(t, 4, over.Used)
		var rows int
		require.NoError(t, testDB.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE project_id=$1`, table), project).Scan(&rows))
		assert.Equal(t, 4, rows, "existing rows stay and no row is written for the refused create")
	})

	t.Run("USE-044 a count error aborts the create and writes no row", func(t *testing.T) {
		project := newProject()
		svc := newService(t, `{"default":{"environments":3}}`, nil)
		err := inTx(t, func(tx pgx.Tx) error {
			if err := svc.AdmitResource(ctx, tx, project, usage.LimitEnvironments, func(context.Context) (int64, error) {
				return 0, errors.New("count failed")
			}); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (project_id, name) VALUES ($1, 'x')`, table), project)
			return err
		})
		require.ErrorIs(t, err, usage.ErrServiceDegraded)
		var rows int
		require.NoError(t, testDB.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE project_id=$1`, table), project).Scan(&rows))
		assert.Zero(t, rows)
	})
}

func TestUSE015_SaturationIntegration(t *testing.T) {
	ctx := t.Context()
	day := time.Date(2026, time.March, 10, 12, 0, 0, 0, time.UTC)

	t.Run("USE-015 a day total at the maximum stays at the maximum", func(t *testing.T) {
		project := newProject()
		svc := newService(t, "", func() time.Time { return day })
		require.NoError(t, svc.Record(ctx, testDB.Pool, project, usage.MeterComputeCost, math.MaxInt64))
		require.NoError(t, svc.Record(ctx, testDB.Pool, project, usage.MeterComputeCost, 7))
		require.NoError(t, svc.Record(ctx, testDB.Pool, project, usage.MeterComputeCost, math.MaxInt64))
		assert.EqualValues(t, math.MaxInt64, usedTotalSaturated(t, project, usage.MeterComputeCost))
	})

	t.Run("USE-015 a sum across days is capped instead of failing the read", func(t *testing.T) {
		project := newProject()
		for _, d := range []time.Time{day, day.AddDate(0, 0, 1)} {
			svc := newService(t, "", func() time.Time { return d })
			require.NoError(t, svc.Record(ctx, testDB.Pool, project, usage.MeterComputeCost, math.MaxInt64-1))
		}
		store := usage.NewCostPGStore(testDB.Pool)
		spend, err := store.GetProjectPeriodSpend(ctx, project, day)
		require.NoError(t, err)
		assert.EqualValues(t, math.MaxInt64, spend)

		used, err := usage.PGStore{}.Used(ctx, testDB.Pool, project, usage.MeterComputeCost, day.AddDate(0, 0, -1), day.AddDate(0, 0, 3))
		require.NoError(t, err)
		assert.EqualValues(t, math.MaxInt64, used)
	})
}

// usedTotalSaturated reads one project's meter through the store, which caps the
// sum, where usedTotal's raw SUM would overflow a bigint scan.
func usedTotalSaturated(t *testing.T, project string, meter usage.Meter) int64 {
	t.Helper()
	used, err := usage.PGStore{}.Used(t.Context(), testDB.Pool, project, meter, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	return used
}

func TestUSE063_MonthBoundaryIntegration(t *testing.T) {
	ctx := t.Context()
	store := usage.NewCostPGStore(testDB.Pool)
	record := func(project string, at time.Time, amount int64) {
		t.Helper()
		svc := newService(t, "", func() time.Time { return at })
		require.NoError(t, svc.Record(ctx, testDB.Pool, project, usage.MeterComputeCost, amount))
	}

	t.Run("USE-063 the last day of a month is not part of the next month's spend", func(t *testing.T) {
		project := newProject()
		record(project, time.Date(2027, time.January, 31, 23, 59, 59, 0, time.UTC), 700)
		record(project, time.Date(2027, time.February, 1, 0, 0, 0, 0, time.UTC), 50)

		jan, err := store.GetProjectPeriodSpend(ctx, project, time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		assert.EqualValues(t, 750, jan, "January's window starts on the first and runs to now")

		feb, err := store.GetProjectPeriodSpend(ctx, project, time.Date(2027, time.February, 1, 0, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		assert.EqualValues(t, 50, feb, "February sees only its own first day")
	})

	t.Run("USE-063 a leap day lands in February and a window that starts after it excludes it", func(t *testing.T) {
		project := newProject()
		record(project, time.Date(2028, time.February, 29, 23, 0, 0, 0, time.UTC), 40)
		record(project, time.Date(2028, time.March, 1, 0, 0, 0, 0, time.UTC), 5)

		feb, err := store.GetProjectPeriodSpend(ctx, project, time.Date(2028, time.February, 1, 0, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		assert.EqualValues(t, 45, feb)
		mar, err := store.GetProjectPeriodSpend(ctx, project, time.Date(2028, time.March, 1, 0, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		assert.EqualValues(t, 5, mar)
	})

	t.Run("USE-063 a window start in another zone is read as its UTC day", func(t *testing.T) {
		project := newProject()
		record(project, time.Date(2027, time.July, 1, 0, 30, 0, 0, time.UTC), 9)
		from := time.Date(2027, time.June, 30, 20, 0, 0, 0, time.FixedZone("west", -5*3600)) // 2027-07-01T01:00Z
		got, err := store.GetProjectPeriodSpend(ctx, project, from)
		require.NoError(t, err)
		assert.EqualValues(t, 9, got)
	})
}
