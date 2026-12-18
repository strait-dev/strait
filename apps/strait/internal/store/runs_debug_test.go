package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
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
