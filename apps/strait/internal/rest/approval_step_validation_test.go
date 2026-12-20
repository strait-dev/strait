package rest

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestApprovalStepApprovers(t *testing.T) {
	t.Parallel()
	step := func(approver string) pipelineStepRequest {
		return pipelineStepRequest{StepRef: "ok", StepType: domain.PipelineStepTypeApproval, ApprovalApprovers: []string{approver}}
	}
	t.Run("PIPE-112 a step that names approvers the approval would refuse is refused when it is saved", func(t *testing.T) {
		t.Parallel()
		for _, approver := range []string{"", " ana", "role:not-a-role-id"} {
			require.ErrorContains(t, checkApprovalStep(step(approver)), "approval_approvers", "%q", approver)
		}
		assert.NoError(t, checkApprovalStep(step("ana")))
	})
}
