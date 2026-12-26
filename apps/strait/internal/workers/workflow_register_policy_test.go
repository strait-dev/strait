package workers

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func TestWorkerRegistrationCarriesTheVersionGonePolicy(t *testing.T) {
	t.Parallel()

	t.Run("WFL-248 a worker's policy reaches the registration, and an unset one keeps the workflow's", func(t *testing.T) {
		t.Parallel()
		defs := []*workerv1.WorkflowDefinition{
			{Slug: "held", VersionGonePolicy: "hold"},
			{Slug: "kept"},
		}
		answer := []*workerv1.WorkflowRegistered{{Slug: "held"}, {Slug: "kept"}}
		reg := &store.WorkflowRegistration{}
		places := checkWorkerDefinitions(defs, answer, reg)
		require.Equal(t, []int{0, 1}, places)
		assert.Equal(t, domain.VersionGoneHold, reg.Workflows[0].VersionGone)
		assert.Empty(t, reg.Workflows[1].VersionGone)
		plain := mustDefinition(t, "held")
		assert.Equal(t, plain.Hash(), reg.Workflows[0].Hash, "the policy is not part of the definition, so it changes no hash")
	})

	t.Run("WFL-248 an unknown policy refuses that workflow alone", func(t *testing.T) {
		t.Parallel()
		defs := []*workerv1.WorkflowDefinition{{Slug: "bad", VersionGonePolicy: "wait"}, {Slug: "good"}}
		answer := []*workerv1.WorkflowRegistered{{Slug: "bad"}, {Slug: "good"}}
		reg := &store.WorkflowRegistration{}
		places := checkWorkerDefinitions(defs, answer, reg)
		assert.Equal(t, []int{1}, places)
		require.NotNil(t, answer[0].GetError())
		assert.Equal(t, workflowCodeBadRequest, answer[0].GetError().GetCode())
		assert.Equal(t, "registration.workflows[0].version_gone_policy", answer[0].GetError().GetField())
		assert.Nil(t, answer[1].GetError())
	})

	t.Run("WFL-248 the answer names the policy the workflow has after the registration", func(t *testing.T) {
		t.Parallel()
		answer := []*workerv1.WorkflowRegistered{{Slug: "order"}}
		answerStored([]store.RegisteredWorkflow{{Slug: "order", WorkflowID: "w1", VersionGone: domain.VersionGoneHold}}, []int{0}, answer)
		assert.Equal(t, "hold", answer[0].GetVersionGonePolicy())
	})
}

func mustDefinition(t *testing.T, slug string) domain.WorkflowDefinition {
	t.Helper()
	def, err := domain.NewWorkflowDefinition("w", &domain.WorkflowDefinitionInput{Slug: slug})
	require.NoError(t, err)
	return def
}

func TestSEC074_WorkerIsToldWhichSlugIsRefused(t *testing.T) {
	t.Parallel()

	refusal := workflowRefusal("registration.workflows[2]", fmt.Errorf("register: %w", store.ErrWorkflowSlug))
	assert.Equal(t, workflowCodeBadRequest, refusal.GetCode())
	assert.Equal(t, "registration.workflows[2].slug", refusal.GetField())
	assert.Equal(t, domain.ErrSlugCharacters.Error(), refusal.GetMessage())
}
