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

func TestHasBulkCancelFilter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		req  BulkCancelAllRequest
		want bool
	}{
		{name: "none"},
		{name: "job", req: BulkCancelAllRequest{JobID: "job-1"}, want: true},
		{name: "batch", req: BulkCancelAllRequest{BatchID: "batch-1"}, want: true},
		{name: "triggered by", req: BulkCancelAllRequest{TriggeredBy: domain.TriggerManual}, want: true},
		{name: "status", req: BulkCancelAllRequest{Status: domain.RunStateQueued}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.want, hasBulkCancelFilter(tt.req))
		})
	}
}

func TestHandleBulkCancelAllMapsRequestToStoreFilter(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "project-1")
	req := BulkCancelAllRequest{
		JobID:       "job-1",
		BatchID:     "batch-1",
		TriggeredBy: domain.TriggerManual,
		Status:      domain.RunStateQueued,
	}
	wantFilter := store.BulkCancelFilter{
		JobID:       req.JobID,
		BatchID:     req.BatchID,
		TriggeredBy: req.TriggeredBy,
		Status:      req.Status,
	}
	ms := &APIStoreMock{
		BulkCancelByFilterScopedFunc: func(_ context.Context, scope store.TenantScope, got store.BulkCancelFilter, now time.Time, reason string) ([]string, error) {
			require.Equal(t, "project-1",
				scope.ProjectID(),
			)
			require.True(
				t, reflect.
					DeepEqual(got,
						wantFilter,
					))
			require.False(t, now.IsZero())
			require.Equal(t, "canceled by user (bulk filter)",

				reason)

			return []string{"run-1", "run-2"}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	output, err := srv.handleBulkCancelAll(ctx, &BulkCancelAllInput{Body: req})
	require.NoError(t, err)
	require.EqualValues(t, 2, output.
		Body["canceled"],
	)

	if got, ok := output.Body["run_ids"].([]string); !ok || !reflect.DeepEqual(got, []string{"run-1", "run-2"}) {
		require.Failf(t, "test failure",

			"run_ids = %#v, want run-1/run-2", output.Body["run_ids"])
	}
}

func TestHandleBulkCancelAllSkipsStoreWhenFilterMissing(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		BulkCancelByFilterScopedFunc: func(context.Context, store.TenantScope, store.BulkCancelFilter, time.Time, string) ([]string, error) {
			require.Fail(t,

				"BulkCancelByFilter must not be called without a filter")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	_, err := srv.handleBulkCancelAll(context.Background(), &BulkCancelAllInput{Body: BulkCancelAllRequest{}})
	require.True(
		t, isHumaStatusError(err,
			400),
	)
}
