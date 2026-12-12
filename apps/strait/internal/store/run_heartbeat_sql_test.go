package store

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sqlRecorder is a DBTX that records the statements sent to Exec.
type sqlRecorder struct {
	DBTX

	statements []string
}

func (r *sqlRecorder) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	r.statements = append(r.statements, sql)
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func TestBeatRunsLocksOnlyWhenSeveralRunsCanMeet(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-092 a beat of one run takes no explicit row lock", func(t *testing.T) {
		t.Parallel()
		db := &sqlRecorder{}

		_, err := New(db).beatRuns(context.Background(), []string{"run-1"}, []int64{0})

		require.NoError(t, err)
		require.Len(t, db.statements, 1)
		assert.NotContains(t, db.statements[0], "FOR NO KEY UPDATE")
		assert.Contains(t, db.statements[0], "UPDATE run_attempts")
	})

	t.Run("RUNS-092 a beat of several runs locks their attempts in run id order", func(t *testing.T) {
		t.Parallel()
		db := &sqlRecorder{}

		_, err := New(db).beatRuns(context.Background(), []string{"run-1", "run-2"}, []int64{0, 0})

		require.NoError(t, err)
		require.Len(t, db.statements, 1)
		assert.Contains(t, db.statements[0], "ORDER BY a.run_id\n\tFOR NO KEY UPDATE OF a")
	})
}
