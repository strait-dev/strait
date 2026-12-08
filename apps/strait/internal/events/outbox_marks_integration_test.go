//go:build integration

package events_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// EVT-064: with an analytics store, the publishing pass marks an event exported
// when the export has no row to write for it, in the same write that marks it
// published. A finished run is left for the export.
func TestPublishMarksRowlessEventsExported(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, eventsDB.CleanTables(ctx))
	setup := benchQueries(t, store.New(eventsDB.Pool))
	project := testutil.ID("outbox-export-mark-project")
	require.NoError(t, setup.CreateProject(ctx, &domain.Project{ID: project, OrgID: testutil.ID("outbox-export-mark-org"), Name: "marks"}))
	job := testutil.MustCreateJob(t, ctx, setup, &testutil.JobOpts{ProjectID: &project})
	run := testutil.MustCreateRun(t, ctx, setup, job, nil)
	require.NoError(t, setup.UpdateRunStatus(ctx, run.ID, run.Status, domain.RunStateRunning, nil))
	require.NoError(t, setup.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))

	relay, err := events.NewRelay(events.Config{
		Store:     events.NewStore(setup),
		Dial:      func(context.Context) (events.Listener, error) { return nil, errors.New("not used by Drain") },
		Analytics: discardAnalytics{},
		Logger:    slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)

	marks := func() map[string]bool {
		rows, err := eventsDB.Pool.Query(ctx, `
			SELECT payload->>'state', exported_at IS NOT NULL FROM event_outbox
			WHERE aggregate_id = $1 AND published_at IS NOT NULL`, run.ID)
		require.NoError(t, err)
		defer rows.Close()
		got := map[string]bool{}
		for rows.Next() {
			var state string
			var exported bool
			require.NoError(t, rows.Scan(&state, &exported))
			got[state] = exported
		}
		require.NoError(t, rows.Err())
		return got
	}

	require.NoError(t, relay.Drain(ctx))
	assert.Equal(t, map[string]bool{"queued": true, "running": true, "completed": false}, marks(),
		"queued and running have no analytics row; the finished run waits for its export")

	require.NoError(t, relay.ExportPending(ctx))
	assert.Equal(t, map[string]bool{"queued": true, "running": true, "completed": true}, marks())
}
