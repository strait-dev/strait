package api

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestSelectBulkCancelableRuns_PartitionsRequestedRuns(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "project-1")
	srv := &Server{}
	runsMap := map[string]*domain.JobRun{
		"run-1":        {ID: "run-1", ProjectID: "project-1", Status: domain.RunStateRunning},
		"run-terminal": {ID: "run-terminal", ProjectID: "project-1", Status: domain.RunStateCompleted},
		"run-cross":    {ID: "run-cross", ProjectID: "project-2", Status: domain.RunStateQueued},
	}

	selection := srv.selectBulkCancelableRuns(ctx, []string{"run-missing", "run-1", "run-terminal", "run-cross"}, runsMap)
	require.True(
		t, reflect.
			DeepEqual(selection.
				cancelableIDs, []string{"run-1"}))
	require.Equal(t, 2, selection.failed)
	require.Equal(t, 1, selection.skipped)

	wantResults := []BulkCancelResult{
		{ID: "run-missing", Status: "failed", Error: "run not found"},
		{ID: "run-terminal", Status: "skipped", Error: "run is already completed"},
		{ID: "run-cross", Status: "failed", Error: "run not found"},
	}
	require.True(
		t, reflect.
			DeepEqual(selection.
				results, wantResults))
}

// A bound key's runs are read inside its environment, so a run of another one is
// reported like a run that does not exist, and nothing is canceled.
func TestHandleBulkCancelRuns_ReadsRunsInTheKeysEnvironment(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "project-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-a")
	ms := &APIStoreMock{
		GetRunsByIDsScopedFunc: func(_ context.Context, scope store.TenantScope, _ []string) (map[string]*domain.JobRun, error) {
			require.Equal(t, "env-a", tenantEnvironmentID(scope))
			return map[string]*domain.JobRun{}, nil
		},
		BulkCancelRunsScopedFunc: func(context.Context, store.TenantScope, []string, time.Time, string) ([]store.BulkCancelResult, error) {
			require.Fail(t, "a run outside the environment must not be canceled")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	out, err := srv.handleBulkCancelRuns(ctx, &BulkCancelRunsInput{Body: BulkCancelRequest{RunIDs: []string{"run-env-b"}}})
	require.NoError(t, err)
	raw, err := json.Marshal(out.Body)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"error":"run not found"`)
}

func TestHandleBulkCancelRunsSkipsStoreCancelWhenNoRunsCancelable(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "project-1")
	ms := &APIStoreMock{
		GetRunsByIDsScopedFunc: func(_ context.Context, _ store.TenantScope, ids []string) (map[string]*domain.JobRun, error) {
			require.True(
				t, reflect.
					DeepEqual(ids,
						[]string{"run-terminal", "run-missing"}))

			return map[string]*domain.JobRun{
				"run-terminal": {
					ID:        "run-terminal",
					ProjectID: "project-1",
					Status:    domain.RunStateCompleted,
				},
			}, nil
		},
		BulkCancelRunsScopedFunc: func(context.Context, store.TenantScope, []string, time.Time, string) ([]store.BulkCancelResult, error) {
			require.Fail(t,

				"BulkCancelRuns must not be called when no runs are cancelable")
			return nil, nil
		},
		CancelDescendantsOfRunsScopedFunc: func(context.Context, store.TenantScope, []string, time.Time, string) (store.CanceledDescendants, error) {
			require.Fail(t,

				"CancelDescendantsOfRunsScoped must not be called when no parent runs were canceled")
			return store.CanceledDescendants{}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	output, err := srv.handleBulkCancelRuns(ctx, &BulkCancelRunsInput{
		Body: BulkCancelRequest{RunIDs: []string{"run-terminal", "run-missing"}},
	})
	require.NoError(t, err)
	require.False(t, output.
		Body.Canceled !=
		0 ||
		output.Body.Skipped != 1 ||
		output.Body.Failed != 1 ||
		output.Body.Total != 2,
	)

	wantResults := []BulkCancelResult{
		{ID: "run-terminal", Status: "skipped", Error: "run is already completed"},
		{ID: "run-missing", Status: "failed", Error: "run not found"},
	}
	require.True(
		t, reflect.
			DeepEqual(output.
				Body.
				Results, wantResults))
}

func TestReportMissedBulkCancels(t *testing.T) {
	t.Parallel()

	srv := &Server{store: &APIStoreMock{
		GetRunsByIDsFunc: func(_ context.Context, ids []string) (map[string]*domain.JobRun, error) {
			require.Equal(t, []string{"run-finished", "run-moved"}, ids)
			return map[string]*domain.JobRun{
				"run-finished": {ID: "run-finished", Status: domain.RunStateCompleted},
				"run-moved":    {ID: "run-moved", Status: domain.RunStateRunning},
			}, nil
		},
	}}
	selection := bulkCancelSelection{cancelableIDs: []string{"run-finished", "run-taken", "run-moved"}}
	taken := []store.BulkCancelResult{{ID: "run-taken", Canceled: true}}

	require.Equal(t, 1, selection.appendStoreResults(taken))
	srv.reportMissedBulkCancels(context.Background(), &selection, taken)

	require.Equal(t, 1, selection.skipped, "D20 a run that finished during the call is skipped")
	require.Equal(t, 1, selection.failed)
	require.Equal(t, []BulkCancelResult{
		{ID: "run-taken", Status: string(domain.RunStateCanceled)},
		{ID: "run-finished", Status: "skipped", Error: "run is already completed"},
		{ID: "run-moved", Status: "failed", Error: "failed to cancel (status may have changed)"},
	}, selection.results)
}
