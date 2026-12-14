package pipelines

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestOnJobRunTerminal_CompensationCompletionMarksPipelineCompensated(t *testing.T) {
	t.Parallel()

	var terminalStatus string
	var pipelineTo domain.PipelineRunStatus
	store := &mockCallbackStore{
		markCompensationRunTerminalFn: func(_ context.Context, jobRunID string, status string, output json.RawMessage, errMsg string, _ time.Time) (*domain.CompensationRun, error) {
			require.Equal(t, "jr-comp", jobRunID)
			require.Equal(t, domain.CompensationCompleted, status)
			require.Equal(t, `{"refunded":true}`, string(output))
			require.Empty(t, errMsg)

			terminalStatus = status
			return &domain.CompensationRun{ID: "cr-1", PipelineRunID: "wfr-1", Status: status}, nil
		},
		countIncompleteCompensationRunsFn: func(_ context.Context, pipelineRunID string) (int, error) {
			require.Equal(t, "wfr-1", pipelineRunID)

			return 0, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
			require.Equal(t, "wfr-1", id)
			require.Equal(t, domain.WfStatusCompensating, from)
			require.Equal(t, domain.WfStatusCompensated, to)
			require.NotNil(t, fields["finished_at"])

			pipelineTo = to
			return nil
		},
	}
	cb := NewStepCallback(store, nil, nil)

	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{
		ID:        "jr-comp",
		ProjectID: "proj-1",
		Status:    domain.RunStateCompleted,
		Result:    json.RawMessage(`{"refunded":true}`),
		Metadata: map[string]string{
			domain.RunMetadataCompensationRunID:         "cr-1",
			domain.RunMetadataCompensationPipelineRunID: "wfr-1",
			domain.RunMetadataCompensationStepRef:       "charge-card",
		},
	})
	require.NoError(t, err)
	require.Equal(t, domain.CompensationCompleted, terminalStatus)
	require.Equal(t, domain.WfStatusCompensated, pipelineTo)
}

func TestOnJobRunTerminal_CompensationFailureMarksPipelineFailed(t *testing.T) {
	t.Parallel()

	var pipelineTo domain.PipelineRunStatus
	store := &mockCallbackStore{
		markCompensationRunTerminalFn: func(_ context.Context, _, status string, _ json.RawMessage, errMsg string, _ time.Time) (*domain.CompensationRun, error) {
			require.Equal(t, domain.CompensationFailed, status)
			require.Equal(t, "refund failed", errMsg)

			return &domain.CompensationRun{ID: "cr-1", PipelineRunID: "wfr-1", Status: status}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
			require.Equal(t, "wfr-1", id)
			require.Equal(t, domain.WfStatusCompensating, from)
			require.Equal(t, domain.WfStatusCompensationFailed, to)
			require.Equal(t, "refund failed", fields["error"])
			require.NotNil(t, fields["finished_at"])

			pipelineTo = to
			return nil
		},
	}
	cb := NewStepCallback(store, nil, nil)

	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{
		ID:        "jr-comp",
		ProjectID: "proj-1",
		Status:    domain.RunStateFailed,
		Error:     "refund failed",
		Metadata: map[string]string{
			domain.RunMetadataCompensationRunID:         "cr-1",
			domain.RunMetadataCompensationPipelineRunID: "wfr-1",
			domain.RunMetadataCompensationStepRef:       "charge-card",
		},
	})
	require.NoError(t, err)
	require.Equal(t, domain.WfStatusCompensationFailed, pipelineTo)
}

func TestIsCompensationJobRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  *domain.JobRun
		want bool
	}{
		{
			name: "nil run",
		},
		{
			name: "nil metadata",
			run:  &domain.JobRun{},
		},
		{
			name: "missing compensation id",
			run:  &domain.JobRun{Metadata: map[string]string{}},
		},
		{
			name: "compensation id present",
			run: &domain.JobRun{
				Metadata: map[string]string{
					domain.RunMetadataCompensationRunID: "cr-1",
				},
			},
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tc.want, isCompensationJobRun(tc.run))
		})
	}
}
