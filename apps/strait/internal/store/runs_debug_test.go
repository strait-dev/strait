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
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

type mockRows struct {
	scanFns []func(dest ...any) error
	idx     int
	err     error
}

func (m *mockRows) Close() {}

func (m *mockRows) Err() error { return m.err }

func (m *mockRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (m *mockRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (m *mockRows) Next() bool {
	if m.idx >= len(m.scanFns) {
		return false
	}
	m.idx++
	return true
}

func (m *mockRows) Scan(dest ...any) error {
	if m.idx == 0 || m.idx > len(m.scanFns) {
		return errors.New("scan called without next")
	}
	return m.scanFns[m.idx-1](dest...)
}

func (m *mockRows) Values() ([]any, error) { return nil, nil }

func (m *mockRows) TypeMap() *pgtype.Map { return nil }
func (m *mockRows) RawValues() [][]byte  { return nil }

func (m *mockRows) Conn() *pgx.Conn { return nil }

func TestGetDebugBundle_DBG020(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	db := &mockDBTX{}

	db.queryRowFn = func(_ context.Context, sql string, _ ...any) pgx.Row {
		require.Contains(t,
			sql, "FROM runs")

		// GetDebugBundle now probes visibility (visible_until) before
		// fetching the full run row; serve a "visible" answer here so
		// the bundle proceeds to its existing happy-path fetch.
		if strings.Contains(sql, "visible_until") {
			return &mockRow{scanFn: func(dest ...any) error {
				require.Len(t,
					dest, 1)

				*mustBe[**time.Time](dest[0]) = nil
				return nil
			}}
		}
		return &mockRow{scanFn: func(dest ...any) error {
			// The 42 columns of a run and the clock of the database.
			require.Len(t, dest, 43)

			*mustBe[*string](dest[0]) = "run-1"
			*mustBe[*string](dest[1]) = "job-1"
			*mustBe[*string](dest[2]) = "proj-1"
			*mustBe[*domain.RunStateName](dest[3]) = domain.RunStateCompleted
			*mustBe[*int](dest[4]) = 1
			*mustBe[*[]byte](dest[5]) = json.RawMessage(`{"input":true}`)
			*mustBe[*[]byte](dest[6]) = json.RawMessage(`{"ok":true}`)
			*mustBe[*[]byte](dest[7]) = json.RawMessage(`{"m":"v"}`)
			*mustBe[*string](dest[10]) = domain.TriggerManual
			*mustBe[*int](dest[18]) = 5
			*mustBe[*int](dest[20]) = 2
			*mustBe[*time.Time](dest[21]) = now
			*mustBe[*bool](dest[24]) = true
			*mustBe[*int](dest[26]) = 0
			// dest[26] = tags, dest[27] = job_version_id, dest[28] = created_by, dest[29] = batch_id, dest[30] = concurrency_key, dest[31] = execution_mode
			return nil
		}}
	}

	db.queryFn = func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
		switch {
		case strings.Contains(sql, "FROM run_events"):
			return &mockRows{scanFns: []func(dest ...any) error{
				func(dest ...any) error {
					*mustBe[*string](dest[0]) = "evt-1"
					*mustBe[*string](dest[1]) = "run-1"
					*mustBe[*domain.EventType](dest[2]) = domain.EventLog
					level := "info"
					*mustBe[**string](dest[3]) = &level
					*mustBe[*string](dest[4]) = "hello"
					*mustBe[*[]byte](dest[5]) = json.RawMessage(`{"k":"v"}`)
					*mustBe[*time.Time](dest[6]) = now
					return nil
				},
			}}, nil
		case strings.Contains(sql, "FROM run_checkpoints"):
			return &mockRows{scanFns: []func(dest ...any) error{
				func(dest ...any) error {
					*mustBe[*string](dest[0]) = "cp-1"
					*mustBe[*string](dest[1]) = "run-1"
					*mustBe[*int](dest[2]) = 1
					*mustBe[*string](dest[3]) = "sdk"
					*mustBe[*[]byte](dest[4]) = json.RawMessage(`{"step":1}`)
					*mustBe[*time.Time](dest[5]) = now
					return nil
				},
			}}, nil
		case strings.Contains(sql, "FROM run_outputs"):
			return &mockRows{scanFns: []func(dest ...any) error{
				func(dest ...any) error {
					*mustBe[*string](dest[0]) = "out-1"
					*mustBe[*string](dest[1]) = "run-1"
					*mustBe[*string](dest[2]) = "result"
					*mustBe[*[]byte](dest[3]) = json.RawMessage(`{"type":"object"}`)
					*mustBe[*[]byte](dest[4]) = json.RawMessage(`{"done":true}`)
					*mustBe[*time.Time](dest[5]) = now
					return nil
				},
			}}, nil
		case strings.Contains(sql, "FROM run_resource_snapshots"):
			return &mockRows{scanFns: nil}, nil
		default:
			require.Failf(t, "test failure", "unexpected query SQL: %s", sql)
			return nil, nil //nolint:nilnil // The fake answers with nothing on purpose.
		}
	}

	q := New(db)
	bundle, err := q.GetDebugBundle(context.Background(), "run-1")
	require.NoError(t, err)
	require.False(t,
		bundle == nil ||
			bundle.Run ==
				nil)
	require.True(t,
		bundle.Run.DebugMode,
	)
	require.False(t,
		len(bundle.Events) != 1 ||
			len(bundle.
				Checkpoints,
			) != 1 ||
			len(bundle.Outputs) !=
				1,
	)
}

func TestUpdateRunDebugMode_DBG002(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{queryFn: unitRunInScope("run-1"), execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			require.Contains(t, sql, "UPDATE runs SET debug_mode")
			require.Equal(t, []any{true, "run-1"}, args)
			return pgconn.NewCommandTag("UPDATE 1"), nil
		}}

		require.NoError(t, New(db).UpdateRunDebugMode(context.Background(), scopedProject(unitScopeProjectID), "run-1", true))
	})

	t.Run("not found", func(t *testing.T) {
		t.Parallel()
		db := &mockDBTX{queryFn: unitRunInScope("missing-run"), execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}}

		err := New(db).UpdateRunDebugMode(context.Background(), scopedProject(unitScopeProjectID), "missing-run", false)
		require.ErrorIs(t, err, ErrRunNotFound)
	})
}

// Regression: GetDebugBundle must return ErrRunNotFound when the run
// has been masked via visible_until <= NOW(). The DLQ age-out flow
// uses this column to take rich-PII rows out of circulation; the
// debug-bundle endpoint must not undo that decision.
func TestGetDebugBundle_MaskedRun_ReturnsNotFound(t *testing.T) {
	t.Parallel()
	masked := time.Now().Add(-time.Minute)
	db := &mockDBTX{queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
		require.Contains(t,
			sql, "visible_until")

		return &mockRow{scanFn: func(dest ...any) error {
			*mustBe[**time.Time](dest[0]) = &masked
			return nil
		}}
	}}
	q := New(db)
	bundle, err := q.GetDebugBundle(context.Background(), "run-1")
	assert.Nil(t, bundle)
	require.ErrorIs(t,
		err, ErrRunNotFound)
}
