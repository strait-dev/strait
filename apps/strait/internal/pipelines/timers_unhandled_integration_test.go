//go:build integration

package pipelines_test

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestConform_TimerDriverUnknownKind(t *testing.T) {
	t.Run("DUR-084 a due timer of a kind the driver does not know stays and is reported", func(t *testing.T) {
		ctx := context.Background()
		s := newTimerStack(t)
		_, err := s.db.Pool.Exec(ctx, `INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES
			('from_a_newer_version', $1, $3, now() - interval '1 hour'),
			('run_deadline', $2, $3, now() - interval '1 second')`,
			testutil.ID("unknown"), "00000000-0000-7000-8000-000000000001", s.project)
		require.NoError(t, err)

		var logs bytes.Buffer
		driver := pipelines.NewTimerDriver(s.queries, s.callback, "", slog.New(slog.NewTextHandler(&logs, nil)))
		taken, err := driver.FireDue(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, taken, "the known timer fires")
		assert.Contains(t, s.timers(t), store.TimerKind("from_a_newer_version"))

		// An overdue timer nobody fires must not keep the leader from sleeping.
		_, waits, err := s.queries.NextTimerDelay(ctx, []store.TimerKind{store.TimerRunDeadline})
		require.NoError(t, err)
		assert.False(t, waits)

		require.NoError(t, driver.ReportUnhandled(ctx))
		assert.Contains(t, logs.String(), "level=ERROR")
		assert.Contains(t, logs.String(), "kind=from_a_newer_version")
		found, err := s.queries.ListUnhandledTimers(ctx, []store.TimerKind{store.TimerRunDeadline})
		require.NoError(t, err)
		require.Len(t, found, 1)
		assert.EqualValues(t, 1, found[0].Count)
		assert.Greater(t, found[0].Oldest, 59*time.Minute)
	})
}
