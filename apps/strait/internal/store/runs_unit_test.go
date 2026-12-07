package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func fillRunScanDest(dest []any, now time.Time, includeOptional bool) {
	*(dest[0].(*string)) = "run-1"
	*(dest[1].(*string)) = "job-1"
	*(dest[2].(*string)) = "project-1"
	*(dest[3].(*domain.RunStateName)) = domain.RunStateCompleted
	*(dest[4].(*int)) = 2
	*(dest[5].(*[]byte)) = []byte(`{"input":true}`)
	*(dest[6].(*[]byte)) = []byte(`{"ok":true}`)
	*(dest[7].(*[]byte)) = []byte(`{"tenant":"acme"}`)
	*(dest[10].(*string)) = domain.TriggerManual
	*(dest[18].(*int)) = 9
	*(dest[20].(*int)) = 3
	*(dest[21].(*time.Time)) = now
	*(dest[24].(*bool)) = true
	*(dest[26].(*int)) = 4
	*(dest[33].(*bool)) = true
	if len(dest) > 37 {
		*(dest[37].(*int64)) = 42
	}

	if !includeOptional {
		return
	}

	runErr := "failed"
	reason := domain.FailureReasonUnreachable
	parentRunID := "parent-1"
	idempotencyKey := "idem-1"
	workflowStepRunID := "step-run-1"
	continuationOf := "previous-run"
	jobVersionID := "version-1"
	createdBy := "user-1"
	batchID := "batch-1"
	concurrencyKey := "tenant-1"
	executionMode := string(domain.ExecutionModeWorker)
	replayedRunID := "replay-1"
	scheduledAt := now.Add(time.Minute)
	startedAt := now.Add(2 * time.Minute)
	finishedAt := now.Add(3 * time.Minute)
	heartbeatAt := now.Add(4 * time.Minute)
	nextRetryAt := now.Add(5 * time.Minute)
	expiresAt := now.Add(6 * time.Minute)

	*(dest[8].(**string)) = &runErr
	*(dest[9].(*domain.FailureReason)) = reason
	*(dest[11].(**time.Time)) = &scheduledAt
	*(dest[12].(**time.Time)) = &startedAt
	*(dest[13].(**time.Time)) = &finishedAt
	*(dest[14].(**time.Time)) = &heartbeatAt
	*(dest[15].(**time.Time)) = &nextRetryAt
	*(dest[16].(**time.Time)) = &expiresAt
	*(dest[17].(**string)) = &parentRunID
	*(dest[19].(**string)) = &idempotencyKey
	*(dest[22].(**string)) = &workflowStepRunID
	*(dest[23].(*[]byte)) = []byte(`{"total_ms":42}`)
	*(dest[25].(**string)) = &continuationOf
	*(dest[27].(*[]byte)) = []byte(`{"region":"iad"}`)
	*(dest[28].(**string)) = &jobVersionID
	*(dest[29].(**string)) = &createdBy
	*(dest[30].(**string)) = &batchID
	*(dest[31].(**string)) = &concurrencyKey
	*(dest[32].(**string)) = &executionMode
	*(dest[34].(**string)) = &replayedRunID
}

func runScanFn(now time.Time, includeOptional bool) func(dest ...any) error {
	return func(dest ...any) error {
		fillRunScanDest(dest, now, includeOptional)
		return nil
	}
}

func TestCreateRunDefaultsAndErrorsUnit(t *testing.T) {
	t.Parallel()

	t.Run("applies generated defaults and nullable insert arguments", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		scheduledAt := createdAt.Add(time.Hour)
		var args []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, gotArgs ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO runs")
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: func(dest ...any) error {
					*(dest[0].(*time.Time)) = createdAt
					return nil
				}}
			},
		}
		run := &domain.JobRun{
			JobID:       "job-1",
			ProjectID:   "project-1",
			ScheduledAt: &scheduledAt,
			Payload:     json.RawMessage(`{"input":true}`),
			Metadata:    map[string]string{"tenant": "acme"},
			Tags:        map[string]string{"region": "iad"},
		}

		require.NoError(t, New(db).CreateRun(context.Background(), run))
		require.NotEmpty(t, run.ID)
		require.Equal(t, createdAt, run.CreatedAt)
		require.Equal(t, domain.RunStateScheduled, run.Status)
		require.Equal(t, 1, run.Attempt)
		require.Equal(t, domain.TriggerManual, run.TriggeredBy)
		require.Len(t, args, 37)
		require.Equal(t, run.ID, args[0])
		require.Nil(t, args[3], "job version id")
		require.Equal(t, domain.RunStateScheduled, args[5])
		require.Nil(t, args[6], "failure reason")
		require.Equal(t, 1, args[7])
		require.Equal(t, defaultJobQueueName, args[9])
		require.Nil(t, args[11], "concurrency key")
		require.Equal(t, string(domain.ExecutionModeHTTP), args[12])
		require.JSONEq(t, `{"input":true}`, string(args[13].(json.RawMessage)))
		require.Nil(t, args[14], "result")
		require.Nil(t, args[15], "error")
		require.JSONEq(t, `{"tenant":"acme"}`, string(args[16].([]byte)))
		require.JSONEq(t, `{"region":"iad"}`, string(args[17].([]byte)))
		require.Nil(t, args[20], "parent run")
		require.Equal(t, domain.TriggerManual, args[25])
		require.Nil(t, args[26], "created by")
		require.Nil(t, args[27], "batch")
		require.Equal(t, false, args[28])
		require.Nil(t, args[29], "idempotency key")
	})

	t.Run("preserves explicit execution mode queue and active status", func(t *testing.T) {
		t.Parallel()

		var args []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, _ string, gotArgs ...any) pgx.Row {
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: func(dest ...any) error {
					*(dest[0].(*time.Time)) = time.Now().UTC()
					return nil
				}}
			},
		}
		run := &domain.JobRun{
			ID:            "run-1",
			JobID:         "job-1",
			ProjectID:     "project-1",
			Status:        domain.RunStateRunning,
			Attempt:       3,
			TriggeredBy:   "workflow",
			ExecutionMode: domain.ExecutionModeWorker,
			QueueName:     "critical",
		}

		require.NoError(t, New(db).CreateRun(context.Background(), run))
		require.Equal(t, domain.RunStateRunning, args[5])
		require.Equal(t, 3, args[7])
		require.Equal(t, "critical", args[9])
		require.Equal(t, string(domain.ExecutionModeWorker), args[12])
		require.Equal(t, "workflow", args[25])
	})

	t.Run("RUNS-012 an empty insert is a missing job, a missing version or a key conflict", func(t *testing.T) {
		t.Parallel()

		emptyInsert := func(jobInProject, versionExists bool) *mockDBTX {
			return &mockDBTX{
				queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
					if strings.Contains(sql, "count(v.version)") {
						return &mockRow{scanFn: func(dest ...any) error {
							*(dest[0].(*bool)) = jobInProject
							*(dest[1].(*bool)) = versionExists
							return nil
						}}
					}
					return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
				},
			}
		}
		run := func(key string) *domain.JobRun {
			return &domain.JobRun{JobID: "job-1", ProjectID: "project-1", IdempotencyKey: key}
		}

		err := New(emptyInsert(true, true)).CreateRun(context.Background(), run("idem-1"))
		require.ErrorIs(t, err, domain.ErrIdempotencyConflict)

		err = New(emptyInsert(false, false)).CreateRun(context.Background(), run("idem-1"))
		require.ErrorIs(t, err, ErrJobNotFound)
		require.NotErrorIs(t, err, ErrJobVersionNotFound)

		err = New(emptyInsert(true, false)).CreateRun(context.Background(), run("idem-1"))
		require.ErrorIs(t, err, ErrJobVersionNotFound)

		err = New(emptyInsert(true, true)).CreateRun(context.Background(), run(""))
		require.ErrorIs(t, err, ErrJobNotFound)
	})

	t.Run("wraps non-idempotent insert errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("write failed") }}
			},
		}
		err := New(db).CreateRun(context.Background(), &domain.JobRun{
			JobID:     "job-1",
			ProjectID: "project-1",
		})
		require.ErrorContains(t, err, "create run: write failed")
		require.NotErrorIs(t, err, domain.ErrIdempotencyConflict)
	})
}

func TestRunStatusAndTokenStateFallbacksUnit(t *testing.T) {
	t.Parallel()

	t.Run("status returns the row in one query", func(t *testing.T) {
		t.Parallel()

		calls := 0
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
				calls++
				require.Contains(t, sql, "FROM runs")
				return &mockRow{scanFn: func(dest ...any) error {
					*(dest[0].(*domain.RunStateName)) = domain.RunStateRunning
					return nil
				}}
			},
		}
		status, err := New(db).GetRunStatus(context.Background(), "run-1")
		require.NoError(t, err)
		require.Equal(t, domain.RunStateRunning, status)
		require.Equal(t, 1, calls)
	})

	t.Run("status maps missing rows and wraps errors", func(t *testing.T) {
		t.Parallel()

		missingDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			},
		}
		_, err := New(missingDB).GetRunStatus(context.Background(), "missing-run")
		require.ErrorIs(t, err, ErrRunNotFound)

		errDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("read failed") }}
			},
		}
		_, err = New(errDB).GetRunStatus(context.Background(), "run-1")
		require.ErrorContains(t, err, "get run status: read failed")
	})

	t.Run("token state returns the row", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(dest ...any) error {
					*(dest[0].(*domain.RunStateName)) = domain.RunStateWaiting
					*(dest[1].(*int)) = 4
					*(dest[2].(*int64)) = 7
					*(dest[3].(*string)) = "project-1"
					return nil
				}}
			},
		}
		got, err := New(db).GetRunTokenState(context.Background(), "run-1")
		require.NoError(t, err)
		require.Equal(t, RunTokenState{State: domain.RunStateWaiting, Attempt: 4, ClaimGeneration: 7, ProjectID: "project-1"}, got)
	})

	t.Run("token state maps and wraps errors", func(t *testing.T) {
		t.Parallel()

		errDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("token failed") }}
			},
		}
		_, err := New(errDB).GetRunTokenState(context.Background(), "run-1")
		require.ErrorContains(t, err, "get run token state: token failed")

		missingDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			},
		}
		_, err = New(missingDB).GetRunTokenState(context.Background(), "run-1")
		require.ErrorIs(t, err, ErrRunNotFound)
	})
}

func TestEnsureRunActiveForAttemptUnit(t *testing.T) {
	t.Parallel()

	t.Run("accepts active matching attempt", func(t *testing.T) {
		t.Parallel()

		var args []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, _ string, gotArgs ...any) pgx.Row {
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: func(dest ...any) error {
					*(dest[0].(*bool)) = true
					return nil
				}}
			},
		}
		err := New(db).EnsureRunActiveForAttempt(context.Background(), "run-1", 3)
		require.NoError(t, err)
		require.Equal(t, []any{"run-1", 3, (*int64)(nil)}, args)

		err = New(db).EnsureRunActiveForAttempt(WithRunClaim(context.Background(), "run-1", 7), "run-1", 3)
		require.NoError(t, err)
		require.Len(t, args, 3)
		claim, ok := args[2].(*int64)
		require.True(t, ok)
		require.NotNil(t, claim)
		require.Equal(t, int64(7), *claim)
	})

	t.Run("returns conflict when run is not active for attempt", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(dest ...any) error {
					*(dest[0].(*bool)) = false
					return nil
				}}
			},
		}
		err := New(db).EnsureRunActiveForAttempt(context.Background(), "run-1", 3)
		require.ErrorIs(t, err, ErrRunConflict)
		require.ErrorContains(t, err, "run run-1 is not active for attempt 3")
	})

	t.Run("wraps scan errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("read failed") }}
			},
		}
		err := New(db).EnsureRunActiveForAttempt(context.Background(), "run-1", 3)
		require.ErrorContains(t, err, "ensure active run: read failed")
	})
}

func TestRunLookupUnit(t *testing.T) {
	t.Parallel()

	t.Run("get run scans hot row", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		var query string
		var args []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, gotArgs ...any) pgx.Row {
				query = sql
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: runScanFn(now, true)}
			},
		}

		run, err := New(db).GetRun(context.Background(), "run-1")

		require.NoError(t, err)
		require.Contains(t, query, "FROM runs r WHERE r.id = $1")
		require.Equal(t, []any{"run-1"}, args)
		require.Equal(t, "run-1", run.ID)
		require.Equal(t, "job-1", run.JobID)
		require.Equal(t, "project-1", run.ProjectID)
		require.Equal(t, domain.RunStateCompleted, run.Status)
		require.Equal(t, 2, run.Attempt)
		require.JSONEq(t, `{"input":true}`, string(run.Payload))
		require.JSONEq(t, `{"ok":true}`, string(run.Result))
		require.Equal(t, map[string]string{"tenant": "acme"}, run.Metadata)
		require.Equal(t, "failed", run.Error)
		require.Equal(t, domain.FailureReasonUnreachable, run.FailureReason)
		require.NotNil(t, run.ExecutionTrace)
		require.Equal(t, int64(42), run.ExecutionTrace.TotalMs)
		require.Equal(t, map[string]string{"region": "iad"}, run.Tags)
		require.Equal(t, domain.ExecutionModeWorker, run.ExecutionMode)
		require.True(t, run.DebugMode)
		require.True(t, run.IsRollback)
		require.Equal(t, "replay-1", run.ReplayedRunID)
	})

	t.Run("get run maps missing and wraps errors", func(t *testing.T) {
		t.Parallel()

		missingDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			},
		}
		run, err := New(missingDB).GetRun(context.Background(), "missing")
		require.Nil(t, run)
		require.ErrorIs(t, err, ErrRunNotFound)

		errDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("read failed") }}
			},
		}
		_, err = New(errDB).GetRun(context.Background(), "run-1")
		require.ErrorContains(t, err, "get run: read failed")
	})

	t.Run("get run with cache version scans the version", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
				require.Contains(t, sql, runCacheVersionColumn)
				return &mockRow{scanFn: runScanFn(now, true)}
			},
		}
		run, version, err := New(db).GetRunWithCacheVersion(context.Background(), "run-1")
		require.NoError(t, err)
		require.Equal(t, "run-1", run.ID)
		require.Equal(t, int64(42), version)
	})

	t.Run("get run with cache version maps missing and wraps errors", func(t *testing.T) {
		t.Parallel()

		missingDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			},
		}
		run, version, err := New(missingDB).GetRunWithCacheVersion(context.Background(), "missing")
		require.Nil(t, run)
		require.Zero(t, version)
		require.ErrorIs(t, err, ErrRunNotFound)

		errDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("read failed") }}
			},
		}
		_, _, err = New(errDB).GetRunWithCacheVersion(context.Background(), "run-1")
		require.ErrorContains(t, err, "get run: read failed")
	})
}

func TestRunLookupByIdempotencyAndPayloadUnit(t *testing.T) {
	t.Parallel()

	t.Run("gets run by idempotency key", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		var args []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, gotArgs ...any) pgx.Row {
				require.Contains(t, sql, "r.idempotency_key = $2")
				require.Contains(t, sql, "now() - INTERVAL '24 hours'")
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: runScanFn(now, false)}
			},
		}

		run, err := New(db).GetRunByIdempotencyKey(context.Background(), "job-1", "idem-1")

		require.NoError(t, err)
		require.Equal(t, "run-1", run.ID)
		require.Equal(t, []any{"job-1", "idem-1"}, args)
	})

	t.Run("idempotency lookup maps not found to nil and wraps scan errors", func(t *testing.T) {
		t.Parallel()

		missingDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			},
		}
		run, err := New(missingDB).GetRunByIdempotencyKey(context.Background(), "job-1", "idem-1")
		require.NoError(t, err)
		require.Nil(t, run)

		errDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("scan failed") }}
			},
		}
		_, err = New(errDB).GetRunByIdempotencyKey(context.Background(), "job-1", "idem-1")
		require.ErrorContains(t, err, "get run by idempotency key: scan failed")
	})

	t.Run("finds recent run by payload", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		payload := json.RawMessage(`{"input":true}`)
		var args []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, gotArgs ...any) pgx.Row {
				require.Contains(t, sql, "r.payload = $2::jsonb")
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: runScanFn(now, false)}
			},
		}

		run, err := New(db).FindRecentRunByPayload(context.Background(), "job-1", payload, now)

		require.NoError(t, err)
		require.Equal(t, "run-1", run.ID)
		require.Equal(t, "job-1", args[0])
		require.JSONEq(t, `{"input":true}`, string(args[1].(json.RawMessage)))
		require.Equal(t, now, args[2])
	})

	t.Run("payload lookup sends nil empty payload and maps errors", func(t *testing.T) {
		t.Parallel()

		var args []any
		missingDB := &mockDBTX{
			queryRowFn: func(_ context.Context, _ string, gotArgs ...any) pgx.Row {
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			},
		}
		run, err := New(missingDB).FindRecentRunByPayload(context.Background(), "job-1", nil, time.Time{})
		require.NoError(t, err)
		require.Nil(t, run)
		require.Nil(t, args[1])

		errDB := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("scan failed") }}
			},
		}
		_, err = New(errDB).FindRecentRunByPayload(context.Background(), "job-1", nil, time.Time{})
		require.ErrorContains(t, err, "find recent run by payload: scan failed")
	})
}

func TestRunAggregateHelpersUnit(t *testing.T) {
	t.Parallel()

	t.Run("counts runs for job since", func(t *testing.T) {
		t.Parallel()

		since := time.Now().UTC()
		var args []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, gotArgs ...any) pgx.Row {
				require.Contains(t, sql, "SELECT count(*) FROM runs WHERE definition_id = $1")
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int)) = 12
					return nil
				}}
			},
		}

		count, err := New(db).CountRunsForJobSince(context.Background(), "job-1", since)

		require.NoError(t, err)
		require.Equal(t, 12, count)
		require.Equal(t, []any{"job-1", since}, args)
	})

	t.Run("wraps count errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("count failed") }}
			},
		}
		_, err := New(db).CountRunsForJobSince(context.Background(), "job-1", time.Time{})
		require.ErrorContains(t, err, "count runs for job since: count failed")
	})

	t.Run("checks descendant terminal state", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name             string
			nonTerminalCount int
			want             bool
		}{
			{name: "all terminal", nonTerminalCount: 0, want: true},
			{name: "has active descendants", nonTerminalCount: 2, want: false},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
						require.Contains(t, sql, "WITH RECURSIVE descendants")
						require.Equal(t, []any{"parent-1"}, args)
						return &mockRow{scanFn: func(dest ...any) error {
							*(dest[0].(*int)) = tt.nonTerminalCount
							return nil
						}}
					},
				}
				got, err := New(db).AreAllDescendantsTerminal(context.Background(), "parent-1")
				require.NoError(t, err)
				require.Equal(t, tt.want, got)
			})
		}
	})

	t.Run("wraps descendant errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("descendants failed") }}
			},
		}
		_, err := New(db).AreAllDescendantsTerminal(context.Background(), "parent-1")
		require.ErrorContains(t, err, "check descendants terminal: descendants failed")
	})

	t.Run("sums run and project daily costs", func(t *testing.T) {
		t.Parallel()

		var runArgs []any
		runDB := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "strait:cost_recorded:")
				runArgs = append([]any(nil), args...)
				return &mockRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int64)) = 99
					return nil
				}}
			},
		}
		total, err := New(runDB).SumRunCostMicrousd(context.Background(), "run-1")
		require.NoError(t, err)
		require.Equal(t, int64(99), total)
		require.Equal(t, []any{"run-1"}, runArgs)

		var projectArgs []any
		projectDB := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "AT TIME ZONE $2")
				projectArgs = append([]any(nil), args...)
				return &mockRow{scanFn: func(dest ...any) error {
					*(dest[0].(*int64)) = 123
					return nil
				}}
			},
		}
		total, err = New(projectDB).SumProjectDailyCostMicrousd(context.Background(), "project-1", "")
		require.NoError(t, err)
		require.Equal(t, int64(123), total)
		require.Equal(t, []any{"project-1", "UTC"}, projectArgs)

		projectArgs = nil
		total, err = New(projectDB).SumProjectDailyCostMicrousd(context.Background(), "project-1", "America/New_York")
		require.NoError(t, err)
		require.Equal(t, int64(123), total)
		require.Equal(t, []any{"project-1", "America/New_York"}, projectArgs)
	})

	t.Run("wraps cost query errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return errors.New("cost failed") }}
			},
		}
		_, err := New(db).SumRunCostMicrousd(context.Background(), "run-1")
		require.ErrorContains(t, err, "sum run cost: cost failed")

		_, err = New(db).SumProjectDailyCostMicrousd(context.Background(), "project-1", "")
		require.ErrorContains(t, err, "sum project daily cost: cost failed")
	})
}

func TestListRunsByJobUnit(t *testing.T) {
	t.Parallel()

	t.Run("scans rows and passes pagination arguments", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		var args []any
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, gotArgs ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "WHERE r.definition_id = $1")
				args = append([]any(nil), gotArgs...)
				return &mockRows{scanFns: []func(dest ...any) error{
					runScanFn(now, false),
				}}, nil
			},
		}

		runs, err := New(db).ListRunsByJob(context.Background(), "job-1", 10, 20)

		require.NoError(t, err)
		require.Len(t, runs, 1)
		require.Equal(t, "run-1", runs[0].ID)
		require.Equal(t, []any{"job-1", 10, 20}, args)
	})

	t.Run("wraps query scan and rows errors", func(t *testing.T) {
		t.Parallel()

		queryErr := errors.New("query failed")
		db := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) { return nil, queryErr },
		}
		_, err := New(db).ListRunsByJob(context.Background(), "job-1", 10, 0)
		require.ErrorContains(t, err, "list runs by job: query failed")

		scanDB := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{scanFns: []func(dest ...any) error{
					func(...any) error { return errors.New("scan failed") },
				}}, nil
			},
		}
		_, err = New(scanDB).ListRunsByJob(context.Background(), "job-1", 10, 0)
		require.ErrorContains(t, err, "list runs by job scan: scan failed")

		rowsDB := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{err: errors.New("rows failed")}, nil
			},
		}
		_, err = New(rowsDB).ListRunsByJob(context.Background(), "job-1", 10, 0)
		require.ErrorContains(t, err, "list runs by job rows: rows failed")
	})
}

func TestListRunsByProjectQueryBuilderUnit(t *testing.T) {
	t.Parallel()

	t.Run("applies every optional filter with value arguments", func(t *testing.T) {
		t.Parallel()

		status := domain.RunStateFailed
		metadataKey := "tenant"
		metadataValue := "acme"
		triggeredBy := "workflow"
		batchID := "batch-1"
		executionMode := domain.ExecutionModeWorker
		reason := domain.FailureReasonCrash
		cursor := time.Now().UTC()
		payload := json.RawMessage(`{"tier":"gold"}`)
		var query string
		var args []any
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, gotArgs ...any) (pgx.Rows, error) {
				query = sql
				args = append([]any(nil), gotArgs...)
				return &mockRows{}, nil
			},
		}

		runs, err := New(db).ListRunsByProject(
			context.Background(),
			"project-1",
			&status,
			&metadataKey,
			&metadataValue,
			&triggeredBy,
			&batchID,
			payload,
			&executionMode,
			&reason,
			25,
			&cursor,
		)

		require.NoError(t, err)
		require.Empty(t, runs)
		require.Contains(t, query, "r.project_id = $1")
		require.Contains(t, query, "r.state = $2")
		require.Contains(t, query, "r.metadata ->> $3 = $4")
		require.Contains(t, query, "r.triggered_by = $5")
		require.Contains(t, query, "r.batch_id = $6")
		require.Contains(t, query, "r.payload @> $7::jsonb")
		require.Contains(t, query, "r.execution_mode = $8")
		require.Contains(t, query, "r.failure_reason = $9")
		require.Contains(t, query, "r.created_at < $10")
		require.Contains(t, query, "LIMIT $11")
		require.Equal(t, []any{
			"project-1",
			string(status),
			metadataKey,
			metadataValue,
			triggeredBy,
			batchID,
			payload,
			string(executionMode),
			reason,
			cursor,
			25,
		}, args)
	})

	t.Run("applies metadata key existence filter", func(t *testing.T) {
		t.Parallel()

		metadataKey := "tenant"
		var query string
		var args []any
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, gotArgs ...any) (pgx.Rows, error) {
				query = sql
				args = append([]any(nil), gotArgs...)
				return &mockRows{}, nil
			},
		}

		runs, err := New(db).ListRunsByProject(
			context.Background(), "project-1", nil, &metadataKey, nil, nil, nil, nil, nil, nil, 10, nil,
		)

		require.NoError(t, err)
		require.Empty(t, runs)
		require.Contains(t, query, "r.metadata ? $2")
		require.Contains(t, query, "LIMIT $3")
		require.Equal(t, []any{"project-1", metadataKey, 10}, args)
	})

	t.Run("wraps query scan and rows errors", func(t *testing.T) {
		t.Parallel()

		queryErr := errors.New("query failed")
		db := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) { return nil, queryErr },
		}
		_, err := New(db).ListRunsByProject(context.Background(), "project-1", nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
		require.ErrorContains(t, err, "list runs by project: query failed")

		scanDB := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{scanFns: []func(dest ...any) error{
					func(...any) error { return errors.New("scan failed") },
				}}, nil
			},
		}
		_, err = New(scanDB).ListRunsByProject(context.Background(), "project-1", nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
		require.ErrorContains(t, err, "list runs by project scan")
		require.ErrorContains(t, err, "scan failed")

		rowsDB := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{err: errors.New("rows failed")}, nil
			},
		}
		_, err = New(rowsDB).ListRunsByProject(context.Background(), "project-1", nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
		require.ErrorContains(t, err, "list runs by project rows: rows failed")
	})
}

func TestListRunsByProjectFilteredQueryBuilderUnit(t *testing.T) {
	t.Parallel()

	t.Run("applies status tag environment and value filters", func(t *testing.T) {
		t.Parallel()

		status := domain.RunStateFailed
		environmentID := "env-prod"
		metadataKey := "tenant"
		metadataValue := "acme"
		triggeredBy := "workflow"
		batchID := "batch-1"
		executionMode := domain.ExecutionModeWorker
		reason := domain.FailureReasonCrash
		cursor := time.Now().UTC()
		payload := json.RawMessage(`{"tier":"gold"}`)
		var query string
		var args []any
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, gotArgs ...any) (pgx.Rows, error) {
				query = sql
				args = append([]any(nil), gotArgs...)
				return &mockRows{}, nil
			},
		}

		runs, err := New(db).ListRunsByProjectFiltered(
			context.Background(),
			"project-1",
			&status,
			nil,
			"team",
			"infra",
			&environmentID,
			&metadataKey,
			&metadataValue,
			&triggeredBy,
			&batchID,
			payload,
			&executionMode,
			&reason,
			25,
			&cursor,
		)

		require.NoError(t, err)
		require.Empty(t, runs)
		require.Contains(t, query, "JOIN jobs j ON j.id = r.definition_id")
		require.Contains(t, query, "r.state = $2")
		require.Contains(t, query, "r.tags ->> $3 = $4")
		require.Contains(t, query, "j.environment_id = $5")
		require.Contains(t, query, "r.metadata ->> $6 = $7")
		require.Contains(t, query, "r.triggered_by = $8")
		require.Contains(t, query, "r.batch_id = $9")
		require.Contains(t, query, "r.payload @> $10::jsonb")
		require.Contains(t, query, "r.execution_mode = $11")
		require.Contains(t, query, "r.failure_reason = $12")
		require.Contains(t, query, "r.created_at < $13")
		require.Contains(t, query, "LIMIT $14")
		require.Equal(t, []any{
			"project-1",
			string(status),
			"team",
			"infra",
			environmentID,
			metadataKey,
			metadataValue,
			triggeredBy,
			batchID,
			payload,
			string(executionMode),
			reason,
			cursor,
			25,
		}, args)
	})

	t.Run("applies status list tag existence and metadata existence filters", func(t *testing.T) {
		t.Parallel()

		emptyEnvironment := ""
		metadataKey := "tenant"
		statuses := []domain.RunStateName{domain.RunStateQueued, domain.RunStateRunning}
		var query string
		var args []any
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, gotArgs ...any) (pgx.Rows, error) {
				query = sql
				args = append([]any(nil), gotArgs...)
				return &mockRows{}, nil
			},
		}

		runs, err := New(db).ListRunsByProjectFiltered(
			context.Background(),
			"project-1",
			nil,
			statuses,
			"team",
			"",
			&emptyEnvironment,
			&metadataKey,
			nil,
			nil,
			nil,
			nil,
			nil,
			nil,
			10,
			nil,
		)

		require.NoError(t, err)
		require.Empty(t, runs)
		require.NotContains(t, query, "JOIN jobs j")
		require.Contains(t, query, "r.state = ANY($2)")
		require.Contains(t, query, "r.tags ? $3")
		require.Contains(t, query, "r.metadata ? $4")
		require.Contains(t, query, "LIMIT $5")
		require.Equal(t, []any{
			"project-1",
			[]string{string(domain.RunStateQueued), string(domain.RunStateRunning)},
			"team",
			metadataKey,
			10,
		}, args)
	})

	t.Run("wraps query scan and rows errors", func(t *testing.T) {
		t.Parallel()

		queryErr := errors.New("query failed")
		db := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) { return nil, queryErr },
		}
		_, err := New(db).ListRunsByProjectFiltered(context.Background(), "project-1", nil, nil, "", "", nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
		require.ErrorContains(t, err, "list runs by project filtered: query failed")

		scanDB := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{scanFns: []func(dest ...any) error{
					func(...any) error { return errors.New("scan failed") },
				}}, nil
			},
		}
		_, err = New(scanDB).ListRunsByProjectFiltered(context.Background(), "project-1", nil, nil, "", "", nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
		require.ErrorContains(t, err, "list runs by project filtered scan: scan failed")

		rowsDB := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{err: errors.New("rows failed")}, nil
			},
		}
		_, err = New(rowsDB).ListRunsByProjectFiltered(context.Background(), "project-1", nil, nil, "", "", nil, nil, nil, nil, nil, nil, nil, nil, 10, nil)
		require.ErrorContains(t, err, "list runs by project filtered rows: rows failed")
	})
}

func TestListFinishedRunsSinceUnit(t *testing.T) {
	t.Parallel()

	t.Run("defaults nonpositive limit and returns empty rows", func(t *testing.T) {
		t.Parallel()

		var args []any
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, gotArgs ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "FROM runs r")
				args = append([]any(nil), gotArgs...)
				return &mockRows{}, nil
			},
		}
		since := time.Now().UTC()

		runs, err := New(db).ListFinishedRunsSince(context.Background(), "project-1", since, "run-0", 0)

		require.NoError(t, err)
		require.Empty(t, runs)
		require.Equal(t, []any{"project-1", since, "run-0", 100}, args)
	})

	t.Run("wraps query and scan errors", func(t *testing.T) {
		t.Parallel()

		queryErr := errors.New("query failed")
		db := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) { return nil, queryErr },
		}
		_, err := New(db).ListFinishedRunsSince(context.Background(), "project-1", time.Now(), "", 10)
		require.ErrorContains(t, err, "list finished runs since: query failed")

		scanDB := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{scanFns: []func(dest ...any) error{
					func(...any) error { return errors.New("scan failed") },
				}}, nil
			},
		}
		_, err = New(scanDB).ListFinishedRunsSince(context.Background(), "project-1", time.Now(), "", 10)
		require.ErrorContains(t, err, "list finished runs since scan: scan failed")
	})

	t.Run("returns rows error directly", func(t *testing.T) {
		t.Parallel()

		rowsErr := errors.New("rows failed")
		db := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{err: rowsErr}, nil
			},
		}
		_, err := New(db).ListFinishedRunsSince(context.Background(), "project-1", time.Now(), "", 10)
		require.ErrorIs(t, err, rowsErr)
	})
}

func TestRunClaimContextUnit(t *testing.T) {
	t.Parallel()

	ctx := WithRunClaims(context.Background(), map[string]int64{"run-1": 3, "run-2": 0, "": 5})

	generation, ok := runClaimGeneration(ctx, "run-1")
	require.True(t, ok)
	require.Equal(t, int64(3), generation)

	_, ok = runClaimGeneration(ctx, "run-2")
	require.False(t, ok, "generation zero names no claim")

	_, ok = runClaimGeneration(WithRunClaim(context.Background(), "run-1", 3), "run-other")
	require.False(t, ok, "a claim fences only the run it holds")
}
