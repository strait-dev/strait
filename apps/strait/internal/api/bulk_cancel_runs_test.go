package api

import (
	"context"
	"reflect"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/require"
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

func TestSelectBulkCancelableRuns_HidesEnvironmentMismatch(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "project-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-a")
	srv := &Server{store: &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			require.Equal(t, "job-env-b",
				id)

			return &domain.Job{ID: id, ProjectID: "project-1", EnvironmentID: "env-b"}, nil
		},
	}}
	runsMap := map[string]*domain.JobRun{
		"run-env-b": {ID: "run-env-b", JobID: "job-env-b", ProjectID: "project-1", Status: domain.RunStateQueued},
	}

	selection := srv.selectBulkCancelableRuns(ctx, []string{"run-env-b"}, runsMap)
	require.Empty(t,
		selection.
			cancelableIDs)
	require.Equal(t, 1, selection.
		failed,
	)

	wantResults := []BulkCancelResult{{ID: "run-env-b", Status: "failed", Error: "run not found"}}
	require.True(
		t, reflect.
			DeepEqual(selection.
				results, wantResults))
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
		CancelChildRunsByParentIDsScopedFunc: func(context.Context, store.ProjectScope, []string, time.Time, string) (int64, error) {
			require.Fail(t,

				"CancelChildRunsByParentIDs must not be called when no parent runs were canceled")
			return 0, nil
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
