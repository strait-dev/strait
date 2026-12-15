package store

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

func TestWorkflowSaveRoundsKeepDecisionsApart(t *testing.T) {
	t.Parallel()
	step := func(kind, state string) WorkflowStepWrite {
		return WorkflowStepWrite{Key: uuid.New(), Type: kind, State: state}
	}
	saves := []WorkflowSave{
		{RunID: "run-1", Steps: []WorkflowStepWrite{step("sleep", StepStateWaiting)}},
		{RunID: "run-1", Steps: []WorkflowStepWrite{step("race", StepStateCompleted)}},
		{RunID: "run-2", Steps: []WorkflowStepWrite{step("run", StepStateCompleted)}},
		{RunID: "run-1", Steps: []WorkflowStepWrite{step("run", StepStateCompleted)}},
		{RunID: "run-2", Steps: []WorkflowStepWrite{step("all", StepStateFailed)}},
		{RunID: "run-3", Steps: []WorkflowStepWrite{step("all", StepStateFailed)}},
	}
	// WFL-140: the close of the losers' waits reads the journal as it was before the statement, so a save that
	// decides a group shares its round with no other save of its run. Saves of other runs still share it.
	assert.Equal(t, [][]int{{0, 2, 3, 5}, {1, 4}}, workflowSaveRounds(saves))
}

func TestWorkflowStepDecides(t *testing.T) {
	t.Parallel()
	assert.True(t, workflowStepDecides(&WorkflowStepWrite{Type: "race", State: StepStateCompleted}))
	assert.True(t, workflowStepDecides(&WorkflowStepWrite{Type: "race", State: StepStateFailed}))
	assert.True(t, workflowStepDecides(&WorkflowStepWrite{Type: "all", State: StepStateFailed}))
	assert.False(t, workflowStepDecides(&WorkflowStepWrite{Type: "all", State: StepStateCompleted}))
	assert.False(t, workflowStepDecides(&WorkflowStepWrite{Type: "select", State: StepStateWaiting}),
		"Strait decides a select when one of its waits resolves")
	assert.False(t, workflowStepDecides(&WorkflowStepWrite{Type: "run", State: StepStateFailed}))
}
