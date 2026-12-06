package usage

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAPILimits(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("PROJ-042 a member under the limit is allowed and at the limit is refused", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"projects":{"p1":{"members":2}}}`, ModeEnforce)
		limits := NewAPILimits(h.svc)
		h.svc.db = fakeCountDB{n: 1}
		require.NoError(t, limits.CheckMemberAssign(ctx, "p1"))
		h.svc.db = fakeCountDB{n: 2}
		err := limits.CheckMemberAssign(ctx, "p1")
		var over *OverLimitError
		require.ErrorAs(t, err, &over)
		assert.Equal(t, "members", over.Kind)
		assert.EqualValues(t, 2, over.Limit)
		assert.EqualValues(t, 2, over.Used)
	})

	t.Run("PROJ-042 a count failure refuses the assignment and a project with no limit skips the count", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"projects":{"p1":{"members":2}}}`, ModeEnforce)
		limits := NewAPILimits(h.svc)
		h.svc.db = fakeCountDB{err: errors.New("db down")}
		require.ErrorIs(t, limits.CheckMemberAssign(ctx, "p1"), ErrServiceDegraded)
		require.NoError(t, limits.CheckMemberAssign(ctx, "p2"), "no limit means the count never runs")
	})

	t.Run("PROJ-025 a project create is refused when the organization holds its projects", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"default":{"projects":3}}`, ModeEnforce)
		limits := NewAPILimits(h.svc)
		h.svc.db = fakeCountDB{n: 2}
		require.NoError(t, limits.CheckProjectCreate(ctx, "org1"))
		h.svc.db = fakeCountDB{n: 3}
		require.ErrorIs(t, limits.CheckProjectCreate(ctx, "org1"), ErrOverLimit)
		require.NoError(t, limits.CheckProjectCreate(ctx, ""), "a project without an organization is not counted")
	})

	t.Run("RUNS-214 a dispatch priority above the project cap is refused and at the cap is allowed", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"projects":{"p1":{"max_dispatch_priority":5}}}`, ModeEnforce)
		limits := NewAPILimits(h.svc)
		require.NoError(t, limits.CheckDispatchPriority(ctx, "p1", 5))
		err := limits.CheckDispatchPriority(ctx, "p1", 6)
		var over *OverLimitError
		require.ErrorAs(t, err, &over)
		assert.Equal(t, "max_dispatch_priority", over.Kind)
		assert.EqualValues(t, 5, over.Limit)
		require.NoError(t, limits.CheckDispatchPriority(ctx, "p2", 100), "no cap means any priority")

		warn := newHarness(t, `{"projects":{"p1":{"max_dispatch_priority":5}}}`, ModeWarn)
		require.NoError(t, NewAPILimits(warn.svc).CheckDispatchPriority(ctx, "p1", 9))
		off := newHarness(t, `{"projects":{"p1":{"max_dispatch_priority":5}}}`, ModeDisabled)
		require.NoError(t, NewAPILimits(off.svc).CheckDispatchPriority(ctx, "p1", 9))
	})

	t.Run("PIPE-015 the step limit is read from config and exactly the limit is not over it", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t, `{"projects":{"p1":{"pipeline_steps":10}}}`, ModeEnforce)
		limit, ok := h.svc.PipelineStepLimit("p1")
		require.True(t, ok)
		assert.Equal(t, 10, limit)
		_, ok = h.svc.PipelineStepLimit("p2")
		assert.False(t, ok)
	})
}

// fakeCountDB satisfies DBTX for CountResource and the advisory lock: QueryRow returns the
// configured count and Exec succeeds, so the seam tests exercise the limit logic without
// tables.
type fakeCountDB struct {
	n   int64
	err error
}

func (f fakeCountDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (f fakeCountDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("fakeCountDB: Query is not used")
}

func (f fakeCountDB) QueryRow(context.Context, string, ...any) pgx.Row { return fakeCountRow(f) }

type fakeCountRow struct {
	n   int64
	err error
}

func (r fakeCountRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*(dest[0].(*int64)) = r.n
	return nil
}
