package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func eventTriggerScanFn(now time.Time, withOptionalFields bool) func(dest ...any) error {
	return func(dest ...any) error {
		*mustBe[*string](dest[0]) = "trigger-1"
		*mustBe[*string](dest[1]) = "event.key"
		*mustBe[*string](dest[2]) = "project-1"
		*mustBe[*string](dest[4]) = "job_run"
		*mustBe[*string](dest[8]) = domain.EventTriggerStatusWaiting
		*mustBe[*int](dest[11]) = 30
		*mustBe[*time.Time](dest[12]) = now
		*mustBe[*time.Time](dest[14]) = now.Add(time.Minute)

		if !withOptionalFields {
			return nil
		}

		environmentID := "env-prod"
		pipelineRunID := "pipeline-run-1"
		pipelineStepRunID := "step-run-1"
		jobRunID := "job-run-1"
		errText := "failed"
		notifyURL := "https://example.com/hook"
		notifyStatus := "pending"
		triggerType := "event"
		sentBy := "api-key-1"
		receivedAt := now.Add(30 * time.Second)

		*mustBe[**string](dest[3]) = &environmentID
		*mustBe[**string](dest[5]) = &pipelineRunID
		*mustBe[**string](dest[6]) = &pipelineStepRunID
		*mustBe[**string](dest[7]) = &jobRunID
		*mustBe[*[]byte](dest[9]) = []byte(`{"request":true}`)
		*mustBe[*[]byte](dest[10]) = []byte(`{"response":true}`)
		*mustBe[**time.Time](dest[13]) = &receivedAt
		*mustBe[**string](dest[15]) = &errText
		*mustBe[**string](dest[16]) = &notifyURL
		*mustBe[**string](dest[17]) = &notifyStatus
		*mustBe[**string](dest[18]) = &triggerType
		*mustBe[**string](dest[19]) = &sentBy

		return nil
	}
}

func TestEventTriggerCreateAndLookupUnit(t *testing.T) {
	t.Parallel()

	t.Run("creates with defaults and nullable fields", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		var args []any
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, gotArgs ...any) (pgconn.CommandTag, error) {
				if strings.Contains(sql, "pg_advisory_xact_lock_shared") {
					return pgconn.NewCommandTag("SELECT 1"), nil
				}
				require.Contains(t, sql, "INSERT INTO run_waits")
				args = append([]any(nil), gotArgs...)
				return pgconn.NewCommandTag("INSERT 0 1"), nil
			},
		}
		trigger := &domain.EventTrigger{
			ID:          "trigger-1",
			EventKey:    "event.key",
			ProjectID:   "project-1",
			SourceType:  "job_run",
			Status:      domain.EventTriggerStatusWaiting,
			TimeoutSecs: 30,
			RequestedAt: now,
			ExpiresAt:   now.Add(time.Minute),
		}

		require.NoError(t, New(db).CreateEventTrigger(context.Background(), trigger))
		require.Len(t, args, 22)
		require.Nil(t, args[3])
		require.Nil(t, args[5])
		require.Nil(t, args[6])
		require.Nil(t, args[7])
		require.Nil(t, args[9])
		require.Nil(t, args[10])
		require.Nil(t, args[15])
		require.Nil(t, args[16])
		require.Empty(t, args[17])
		require.Equal(t, "event", args[18])
		require.Empty(t, args[19])
	})

	t.Run("wraps create errors", func(t *testing.T) {
		t.Parallel()

		createErr := errors.New("insert failed")
		db := &mockDBTX{
			execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
				return pgconn.CommandTag{}, createErr
			},
		}

		err := New(db).CreateEventTrigger(context.Background(), &domain.EventTrigger{})
		require.ErrorContains(t, err, "create event trigger")
		require.ErrorIs(t, err, createErr)
	})

	t.Run("lookup variants handle rows missing and scan errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			call       func(*Queries) (*domain.EventTrigger, error)
			wantSQL    string
			wantArgs   []any
			wantWrap   string
			noRowsNil  bool
			withResult bool
		}{
			{
				name: "job run success",
				call: func(q *Queries) (*domain.EventTrigger, error) {
					return q.GetEventTriggerByJobRunID(context.Background(), "job-run-1")
				},
				wantSQL:    "WHERE job_run_id = $1",
				wantArgs:   []any{"job-run-1"},
				withResult: true,
			},
			{
				name: "step run scan error",
				call: func(q *Queries) (*domain.EventTrigger, error) {
					return q.GetEventTriggerByStepRunID(context.Background(), "step-run-1")
				},
				wantSQL:  "WHERE pipeline_step_run_id = $1",
				wantArgs: []any{"step-run-1"},
				wantWrap: "get event trigger by step run id",
			},
			{
				name: "job run scan error",
				call: func(q *Queries) (*domain.EventTrigger, error) {
					return q.GetEventTriggerByJobRunID(context.Background(), "job-run-1")
				},
				wantSQL:  "WHERE job_run_id = $1",
				wantArgs: []any{"job-run-1"},
				wantWrap: "get event trigger by job run id",
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				now := time.Now().UTC()
				scanErr := errors.New("scan failed")
				db := &mockDBTX{
					queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
						require.Contains(t, sql, tc.wantSQL)
						require.Equal(t, tc.wantArgs, args)
						if tc.withResult {
							return &mockRow{scanFn: eventTriggerScanFn(now, true)}
						}
						if tc.noRowsNil {
							return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
						}
						return &mockRow{scanFn: func(...any) error { return scanErr }}
					},
				}

				got, err := tc.call(New(db))
				if tc.withResult {
					require.NoError(t, err)
					require.Equal(t, "trigger-1", got.ID)
					require.Equal(t, "env-prod", got.EnvironmentID)
					require.Equal(t, "pipeline-run-1", got.PipelineRunID)
					require.Equal(t, "step-run-1", got.PipelineStepRunID)
					require.Equal(t, "job-run-1", got.JobRunID)
					require.JSONEq(t, `{"request":true}`, string(got.RequestPayload))
					require.JSONEq(t, `{"response":true}`, string(got.ResponsePayload))
					require.Equal(t, "failed", got.Error)
					require.Equal(t, "https://example.com/hook", got.NotifyURL)
					require.Equal(t, "pending", got.NotifyStatus)
					require.Equal(t, "event", got.TriggerType)
					require.Equal(t, "api-key-1", got.SentBy)
					return
				}
				if tc.noRowsNil {
					require.NoError(t, err)
					require.Nil(t, got)
					return
				}
				require.ErrorContains(t, err, tc.wantWrap)
				require.ErrorIs(t, err, scanErr)
			})
		}
	})
}

func TestEventTriggerUpdateUnit(t *testing.T) {
	t.Parallel()

	t.Run("updates status and maps not found", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		var args []any
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, gotArgs ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "UPDATE run_waits")
				args = append([]any(nil), gotArgs...)
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}

		require.NoError(t, New(db).UpdateEventTriggerStatus(context.Background(), "trigger-1", domain.EventTriggerStatusReceived, json.RawMessage(`{"ok":true}`), &now, ""))
		require.Equal(t, []any{domain.EventTriggerStatusReceived, json.RawMessage(`{"ok":true}`), &now, nil, "trigger-1"}, args)

		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		err := New(db).UpdateEventTriggerStatus(context.Background(), "missing", domain.EventTriggerStatusReceived, nil, nil, "")
		require.ErrorContains(t, err, "event trigger not found")

		updateErr := errors.New("update failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, updateErr
		}
		err = New(db).UpdateEventTriggerStatus(context.Background(), "trigger-1", domain.EventTriggerStatusReceived, nil, nil, "")
		require.ErrorContains(t, err, "update event trigger status")
		require.ErrorIs(t, err, updateErr)
	})

	t.Run("updates status from and distinguishes conflicts", func(t *testing.T) {
		t.Parallel()

		var queryRowErr error
		db := &mockDBTX{
			execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}

		require.NoError(t, New(db).UpdateEventTriggerStatusFrom(context.Background(), "trigger-1", domain.EventTriggerStatusWaiting, domain.EventTriggerStatusReceived, nil, nil, ""))

		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		db.queryRowFn = func(_ context.Context, sql string, args ...any) pgx.Row {
			require.Contains(t, sql, "SELECT status")
			require.Len(t, args, 1)
			return &mockRow{scanFn: func(dest ...any) error {
				if queryRowErr != nil {
					return queryRowErr
				}
				*mustBe[*string](dest[0]) = domain.EventTriggerStatusReceived
				return nil
			}}
		}

		err := New(db).UpdateEventTriggerStatusFrom(context.Background(), "trigger-1", domain.EventTriggerStatusWaiting, domain.EventTriggerStatusReceived, nil, nil, "")
		require.ErrorIs(t, err, ErrEventTriggerConflict)
		require.ErrorContains(t, err, "actual received")

		queryRowErr = pgx.ErrNoRows
		err = New(db).UpdateEventTriggerStatusFrom(context.Background(), "missing", domain.EventTriggerStatusWaiting, domain.EventTriggerStatusReceived, nil, nil, "")
		require.ErrorContains(t, err, "event trigger not found")

		queryRowErr = errors.New("read failed")
		err = New(db).UpdateEventTriggerStatusFrom(context.Background(), "trigger-1", domain.EventTriggerStatusWaiting, domain.EventTriggerStatusReceived, nil, nil, "")
		require.ErrorContains(t, err, "read event trigger status after conflict")

		updateErr := errors.New("cas failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, updateErr
		}
		err = New(db).UpdateEventTriggerStatusFrom(context.Background(), "trigger-1", domain.EventTriggerStatusWaiting, domain.EventTriggerStatusReceived, nil, nil, "")
		require.ErrorContains(t, err, "update event trigger status from waiting")
		require.ErrorIs(t, err, updateErr)
	})

	t.Run("updates notify status", func(t *testing.T) {
		t.Parallel()

		execErr := errors.New("exec failed")
		db := &mockDBTX{}
		db.execFn = func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			require.Contains(t, sql, "notify_status")
			require.Equal(t, []any{"sent", "trigger-1"}, args)
			return pgconn.NewCommandTag("UPDATE 1"), nil
		}
		require.NoError(t, New(db).UpdateEventTriggerNotifyStatus(context.Background(), "trigger-1", "sent"))

		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		err := New(db).UpdateEventTriggerNotifyStatus(context.Background(), "missing", "sent")
		require.ErrorContains(t, err, "event trigger not found")

		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, execErr
		}
		err = New(db).UpdateEventTriggerNotifyStatus(context.Background(), "trigger-1", "sent")
		require.ErrorContains(t, err, "update event trigger notify status")
		require.ErrorIs(t, err, execErr)
	})
}

func TestEventTriggerListUnit(t *testing.T) {
	t.Parallel()

	t.Run("lists by project with every optional filter", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		cursor := now.Add(time.Minute)
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "environment_id = $2")
				require.Contains(t, sql, "status = $3")
				require.Contains(t, sql, "pipeline_run_id = $4")
				require.Contains(t, sql, "source_type = $5")
				require.Contains(t, sql, "requested_at < $6")
				require.Contains(t, sql, "LIMIT $7")
				require.Equal(t, []any{unitScopeProjectID, unitScopeEnvironmentID, "waiting", "pipeline-run-1", "pipeline_step", cursor, 25}, args)
				return &mockRows{scanFns: []func(dest ...any) error{eventTriggerScanFn(now, true)}}, nil
			},
		}

		got, err := New(db).ListEventTriggersByProjectScoped(context.Background(), scopedEnvironment(), "waiting", "pipeline-run-1", "pipeline_step", 25, &domain.PageCursor{CreatedAt: cursor})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, "env-prod", got[0].EnvironmentID)
	})

	t.Run("lists by project maps query scan and row errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			queryErr   error
			scanErr    error
			rowErr     error
			wantString string
		}{
			{name: "query", queryErr: errors.New("query failed"), wantString: "list event triggers by project"},
			{name: "scan", scanErr: errors.New("scan failed"), wantString: "scan event trigger"},
			{name: "rows", rowErr: errors.New("rows failed"), wantString: "list event triggers by project rows"},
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

				_, err := New(db).ListEventTriggersByProjectScoped(context.Background(), scopedProject(unitScopeProjectID), "", "", "", 10, nil)
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})

	t.Run("lists received triggers with stale steps", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "UNION ALL")
				require.Empty(t, args)
				return &mockRows{scanFns: []func(dest ...any) error{eventTriggerScanFn(now, false)}}, nil
			},
		}

		got, err := New(db).ListReceivedEventTriggersWithStaleSteps(context.Background())
		require.NoError(t, err)
		require.Len(t, got, 1)

		tests := []struct {
			name       string
			queryErr   error
			scanErr    error
			rowErr     error
			wantString string
		}{
			{name: "query", queryErr: errors.New("query failed"), wantString: "list received event triggers with stale steps"},
			{name: "scan", scanErr: errors.New("scan failed"), wantString: "scan stale event trigger"},
			{name: "rows", rowErr: errors.New("rows failed"), wantString: "list received event triggers with stale steps rows"},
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

				_, err := New(db).ListReceivedEventTriggersWithStaleSteps(context.Background())
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})
}

func TestEventTriggerCancelAndRetentionUnit(t *testing.T) {
	t.Parallel()

	t.Run("cancels job triggers", func(t *testing.T) {
		t.Parallel()

		var args []any
		db := &mockDBTX{
			execFn: func(_ context.Context, _ string, gotArgs ...any) (pgconn.CommandTag, error) {
				args = append([]any(nil), gotArgs...)
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}

		require.NoError(t, New(db).CancelEventTriggerByJobRun(context.Background(), "job-run-1"))
		require.Equal(t, []any{"job-run-1"}, args)

		execErr := errors.New("cancel failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, execErr
		}
		err := New(db).CancelEventTriggerByJobRun(context.Background(), "job-run-1")
		require.ErrorContains(t, err, "cancel event trigger for job run")
		require.ErrorIs(t, err, execErr)
	})

	t.Run("counts and deletes finished triggers", func(t *testing.T) {
		t.Parallel()

		before := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "COUNT(*)")
				require.Equal(t, []any{before}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*int64](dest[0]) = 42
					return nil
				}}
			},
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "DELETE FROM run_waits")
				require.Equal(t, []any{before, 100}, args)
				return pgconn.NewCommandTag("DELETE 7"), nil
			},
		}

		count, err := New(db).CountEventTriggersFinishedBefore(context.Background(), before)
		require.NoError(t, err)
		require.EqualValues(t, 42, count)

		deleted, err := New(db).DeleteEventTriggersFinishedBefore(context.Background(), before, 100)
		require.NoError(t, err)
		require.EqualValues(t, 7, deleted)

		queryErr := errors.New("count failed")
		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return queryErr }}
		}
		_, err = New(db).CountEventTriggersFinishedBefore(context.Background(), before)
		require.ErrorContains(t, err, "count old event triggers")
		require.ErrorIs(t, err, queryErr)

		execErr := errors.New("delete failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, execErr
		}
		_, err = New(db).DeleteEventTriggersFinishedBefore(context.Background(), before, 100)
		require.ErrorContains(t, err, "delete old event triggers")
		require.ErrorIs(t, err, execErr)
	})

	t.Run("counts and deletes finished project triggers", func(t *testing.T) {
		t.Parallel()

		before := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "project_id = $1")
				require.Equal(t, []any{unitScopeProjectID, unitScopeEnvironmentID, before}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*int64](dest[0]) = 12
					return nil
				}}
			},
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "project_id = $1")
				require.Equal(t, []any{unitScopeProjectID, unitScopeEnvironmentID, before, 50}, args)
				return pgconn.NewCommandTag("DELETE 5"), nil
			},
		}

		count, err := New(db).CountEventTriggersFinishedBeforeForProject(context.Background(), scopedEnvironment(), before)
		require.NoError(t, err)
		require.EqualValues(t, 12, count)

		deleted, err := New(db).DeleteEventTriggersFinishedBeforeForProject(context.Background(), scopedEnvironment(), before, 50)
		require.NoError(t, err)
		require.EqualValues(t, 5, deleted)

		queryErr := errors.New("count failed")
		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return queryErr }}
		}
		_, err = New(db).CountEventTriggersFinishedBeforeForProject(context.Background(), scopedEnvironment(), before)
		require.ErrorContains(t, err, "count old project event triggers")
		require.ErrorIs(t, err, queryErr)

		execErr := errors.New("delete failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, execErr
		}
		_, err = New(db).DeleteEventTriggersFinishedBeforeForProject(context.Background(), scopedEnvironment(), before, 50)
		require.ErrorContains(t, err, "delete old project event triggers")
		require.ErrorIs(t, err, execErr)
	})
}
