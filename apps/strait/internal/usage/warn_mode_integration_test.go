//go:build integration

package usage_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

func serviceIn(t *testing.T, mode usage.Mode, limits string) *usage.Service {
	t.Helper()
	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: testDB.Pool, Limits: parsed, Mode: mode})
	require.NoError(t, err)
	return svc
}

// held runs a statement in a transaction that stays open until the test ends, so that
// whoever wants the lock it took waits.
func held(t *testing.T, sql string, args ...any) {
	t.Helper()
	ctx := context.WithoutCancel(t.Context())
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	_, err = tx.Exec(ctx, sql, args...)
	require.NoError(t, err)
}

const holdAdvisoryLock = `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`

// A check that fails inside the caller's transaction decides by the mode: warn lets the call
// through and the transaction goes on, enforce refuses it and nothing is written.
func TestFailedCheckInsideTheCallersTransaction_USE203(t *testing.T) {
	ctx := t.Context()

	// impatient runs fn in a transaction that does not wait long for a lock or a statement, and
	// writes a meter after it, as a trigger writes its run.
	impatient := func(t *testing.T, project, setting string, fn func(tx pgx.Tx) error) error {
		t.Helper()
		return inTx(t, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SET LOCAL `+setting); err != nil {
				return err
			}
			if err := fn(tx); err != nil {
				return err
			}
			return usage.PGStore{}.Add(ctx, tx, project, usage.MeterTokenCost, time.Now(), 1)
		})
	}
	admitOne := func(svc *usage.Service, project string) func(tx pgx.Tx) error {
		return func(tx pgx.Tx) error {
			_, err := svc.Admit(ctx, tx, project, usage.MeterRuns, 1)
			return err
		}
	}

	for _, setting := range []string{"lock_timeout = '50ms'", "statement_timeout = '50ms'"} {
		t.Run("USE-203 warn mode counts the run when its check ends with "+setting, func(t *testing.T) {
			project := newProject()
			held(t, holdAdvisoryLock, "usage:"+project+":"+string(usage.MeterRuns))

			err := impatient(t, project, setting, admitOne(serviceIn(t, usage.ModeWarn, dailyLimit("1000")), project))

			require.NoError(t, err, "warn mode never refuses a run")
			assert.EqualValues(t, 1, counted(t, project))
			assert.EqualValues(t, 1, usedTotal(t, testDB.Pool, project, usage.MeterTokenCost), "the transaction went on")
		})

		t.Run("USE-204 enforce mode refuses the run when its check ends with "+setting, func(t *testing.T) {
			project := newProject()
			held(t, holdAdvisoryLock, "usage:"+project+":"+string(usage.MeterRuns))

			err := impatient(t, project, setting, admitOne(serviceIn(t, usage.ModeEnforce, dailyLimit("1000")), project))

			var degraded *usage.DegradedError
			require.ErrorAs(t, err, &degraded)
			assert.Zero(t, counted(t, project))
			assert.Zero(t, usedTotal(t, testDB.Pool, project, usage.MeterTokenCost), "nothing of the transaction is left")
		})
	}

	const limits = `{"default":{"jobs":5,"stored_events":5}}`
	checks := map[string]struct {
		hold   string
		args   func(project string) []any
		create func(svc *usage.Service, tx pgx.Tx, project string) error
	}{
		"a create": {
			hold: holdAdvisoryLock, args: func(p string) []any { return []any{"usage:" + p + ":jobs"} },
			create: func(svc *usage.Service, tx pgx.Tx, project string) error {
				return svc.AdmitCreate(ctx, tx, project, usage.LimitJobs)
			},
		},
		"the lock ahead of several creates": {
			hold: holdAdvisoryLock, args: func(p string) []any { return []any{"usage:" + p + ":jobs"} },
			create: func(svc *usage.Service, tx pgx.Tx, project string) error {
				return svc.LockCreate(ctx, tx, project, usage.LimitJobs)
			},
		},
		"a stored event": {
			hold: `LOCK TABLE project_event_counts IN ACCESS EXCLUSIVE MODE`, args: func(string) []any { return nil },
			create: func(svc *usage.Service, tx pgx.Tx, project string) error {
				return svc.AdmitStoredEvents(ctx, tx, project)
			},
		},
	}
	for name, tc := range checks {
		t.Run("USE-203 warn mode lets "+name+" through when its check fails", func(t *testing.T) {
			project := newProject()
			held(t, tc.hold, tc.args(project)...)
			svc := serviceIn(t, usage.ModeWarn, limits)

			err := impatient(t, project, "lock_timeout = '50ms'", func(tx pgx.Tx) error { return tc.create(svc, tx, project) })

			require.NoError(t, err)
			assert.EqualValues(t, 1, usedTotal(t, testDB.Pool, project, usage.MeterTokenCost), "the transaction went on")
		})

		t.Run("USE-204 enforce mode refuses "+name+" when its check fails", func(t *testing.T) {
			project := newProject()
			held(t, tc.hold, tc.args(project)...)
			svc := serviceIn(t, usage.ModeEnforce, limits)

			err := impatient(t, project, "lock_timeout = '50ms'", func(tx pgx.Tx) error { return tc.create(svc, tx, project) })

			var degraded *usage.DegradedError
			require.ErrorAs(t, err, &degraded)
			assert.Zero(t, usedTotal(t, testDB.Pool, project, usage.MeterTokenCost))
		})
	}
}

// Warn mode reads its counts with a statement of its own. It must count what enforce mode
// counts, or a breach would be reported for the wrong number.
func TestWarnModeCounts_USE039(t *testing.T) {
	ctx := t.Context()
	project := newProject()
	node, _ := leasingNode(t, dailyLimit("1000"), quiet)
	warm(t, node, project)
	require.NoError(t, usage.PGStore{}.Add(ctx, testDB.Pool, project, usage.MeterRuns, time.Now().AddDate(0, 0, -40), 7))
	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)
	today := usage.Day(time.Now())
	froms := []time.Time{today, today.AddDate(0, 0, -60), today.AddDate(0, 0, 5)}
	tos := []time.Time{today.AddDate(0, 0, 1), today.AddDate(0, 0, 1), today.AddDate(0, 0, 6)}
	q := store.New(testDB.Pool)

	committed, err := q.UsageCommitted(ctx, scope, usage.MeterRuns, froms, tos)
	require.NoError(t, err)
	used, failure, err := q.CountUsageToCheck(ctx, scope, "usage:test", usage.MeterRuns, froms, tos)
	require.NoError(t, err)

	require.Empty(t, failure)
	want := make([]int64, len(committed))
	for i, c := range committed {
		want[i] = c.Used
	}
	assert.Positive(t, want[0])
	assert.Equal(t, want[0]+7, want[1])
	assert.Equal(t, want, used)

	var breach *usage.OverLimitError
	parsed, err := usage.ParseLimits(dailyLimit("1"))
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{
		Store: usage.PGStore{}, DB: testDB.Pool, Limits: parsed, Mode: usage.ModeWarn,
		OnBreach: func(e *usage.OverLimitError) { breach = e },
	})
	require.NoError(t, err)
	require.NoError(t, admit(t, svc, project, 1))
	require.NotNil(t, breach, "the breach is reported")
	assert.Equal(t, domain.UsageMeterRuns, breach.Meter)
	assert.Equal(t, want[0], breach.Used)
	assert.Equal(t, want[0]+1, counted(t, project), "and the run is counted")
}
