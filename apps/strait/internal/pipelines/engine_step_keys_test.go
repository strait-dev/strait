package pipelines

import (
	"testing"

	"github.com/stretchr/testify/require"
)

var pipelineStepKeySink string

func TestPipelineStepKeys_PIPE075(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		got  string
		want string
	}{
		{
			name: "approval id",
			got:  pipelineApprovalID("step-run-123"),
			want: "approval:step-run-123",
		},
		{
			name: "approval event key",
			got:  pipelineApprovalEventKey("pipeline-run-456", "approve-invoice"),
			want: "approval:pipeline-run-456:approve-invoice",
		},
		{
			name: "approval event trigger id",
			got:  pipelineApprovalEventTriggerID("step-run-123"),
			want: "evt:approval:step-run-123",
		},
		{
			name: "cost gate approval id",
			got:  pipelineCostGateApprovalID("step-run-123"),
			want: "costgate:step-run-123",
		},
		{
			name: "event trigger id",
			got:  pipelineEventTriggerID("step-run-123"),
			want: "evt:step-run-123",
		},
		{
			name: "sleep trigger id",
			got:  pipelineSleepTriggerID("step-run-123"),
			want: "slp:step-run-123",
		},
		{
			name: "sleep event key",
			got:  pipelineSleepEventKey("pipeline-run-456", "sleep-until-ready"),
			want: "sleep:pipeline-run-456:sleep-until-ready",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, tt.got)
		})
	}
}

func BenchmarkPipelineStepKeys(b *testing.B) {
	stepRunID := "step-run-01JYQ7S5H2W8M9N3Q4R5T6V7WX"
	pipelineRunID := "pipeline-run-01JYQ7S5H2W8M9N3Q4R5T6V7WY"
	stepRef := "approval-gate-for-regional-fulfillment"

	b.Run("ApprovalID", func(b *testing.B) {
		for b.Loop() {
			pipelineStepKeySink = pipelineApprovalID(stepRunID)
		}
	})
	b.Run("ApprovalEventKey", func(b *testing.B) {
		for b.Loop() {
			pipelineStepKeySink = pipelineApprovalEventKey(pipelineRunID, stepRef)
		}
	})
	b.Run("ApprovalEventTriggerID", func(b *testing.B) {
		for b.Loop() {
			pipelineStepKeySink = pipelineApprovalEventTriggerID(stepRunID)
		}
	})
	b.Run("CostGateApprovalID", func(b *testing.B) {
		for b.Loop() {
			pipelineStepKeySink = pipelineCostGateApprovalID(stepRunID)
		}
	})
	b.Run("EventTriggerID", func(b *testing.B) {
		for b.Loop() {
			pipelineStepKeySink = pipelineEventTriggerID(stepRunID)
		}
	})
	b.Run("SleepTriggerID", func(b *testing.B) {
		for b.Loop() {
			pipelineStepKeySink = pipelineSleepTriggerID(stepRunID)
		}
	})
	b.Run("SleepEventKey", func(b *testing.B) {
		for b.Loop() {
			pipelineStepKeySink = pipelineSleepEventKey(pipelineRunID, stepRef)
		}
	})
}
