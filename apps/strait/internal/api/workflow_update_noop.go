package api

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"strait/internal/domain"
)

// workflowDefinitionUnchanged reports whether an edit leaves the pipeline
// definition exactly as it was, so the save can return the existing version
// instead of cutting a new one. Anything it cannot prove equal counts as a
// change, which keeps the old behaviour of writing a new version.
func workflowDefinitionUnchanged(before, after *domain.Workflow, requestedSteps *[]workflowStepRequest, candidate, existing []domain.WorkflowStep) bool {
	if before.Name != after.Name ||
		before.Slug != after.Slug ||
		before.Description != after.Description ||
		before.Enabled != after.Enabled ||
		before.TimeoutSecs != after.TimeoutSecs ||
		before.MaxConcurrentRuns != after.MaxConcurrentRuns ||
		before.MaxParallelSteps != after.MaxParallelSteps ||
		before.Cron != after.Cron ||
		before.CronTimezone != after.CronTimezone ||
		before.SkipIfRunning != after.SkipIfRunning ||
		before.VersionPolicy != after.VersionPolicy ||
		before.BackwardsCompatible != after.BackwardsCompatible ||
		!maps.Equal(before.Tags, after.Tags) {
		return false
	}
	if requestedSteps == nil {
		return true
	}
	if len(candidate) != len(existing) {
		return false
	}
	existingByRef := make(map[string]domain.WorkflowStep, len(existing))
	for _, step := range existing {
		existingByRef[step.StepRef] = step
	}
	for _, step := range candidate {
		current, ok := existingByRef[step.StepRef]
		if !ok || !workflowStepDefinitionEqual(step, current) {
			return false
		}
	}
	return true
}

// workflowStepDefinitionEqual compares the fields a caller defines. Identity
// and timestamps are ignored, empty and missing lists are the same, and JSON
// fields are compared by value so jsonb re-formatting is not a change.
func workflowStepDefinitionEqual(a, b domain.WorkflowStep) bool {
	a, b = normalizedWorkflowStepDefinition(a), normalizedWorkflowStepDefinition(b)
	rawFields := [][2]json.RawMessage{
		{a.Condition, b.Condition},
		{a.Payload, b.Payload},
		{a.StageNotifications, b.StageNotifications},
		{a.EventFilterExpr, b.EventFilterExpr},
	}
	for _, pair := range rawFields {
		if !workflowDefinitionJSONEqual(pair[0], pair[1]) {
			return false
		}
	}
	a.Condition, b.Condition = nil, nil
	a.Payload, b.Payload = nil, nil
	a.StageNotifications, b.StageNotifications = nil, nil
	a.EventFilterExpr, b.EventFilterExpr = nil, nil

	left, errLeft := json.Marshal(a)
	right, errRight := json.Marshal(b)
	return errLeft == nil && errRight == nil && bytes.Equal(left, right)
}

func normalizedWorkflowStepDefinition(step domain.WorkflowStep) domain.WorkflowStep {
	step.ID = ""
	step.WorkflowID = ""
	step.CreatedAt = time.Time{}
	step.StepType = step.StepType.OrJob()
	if step.OnFailure == "" {
		step.OnFailure = domain.FailWorkflow
	}
	// The store fills these on insert, so a request that omits them matches a
	// stored step that carries the default.
	if step.RetryBackoff == "" {
		step.RetryBackoff = domain.RetryBackoffExponential
	}
	if step.ResourceClass == "" {
		step.ResourceClass = "small"
	}
	step.DependsOn = workflowDefinitionSortedList(step.DependsOn)
	step.ApprovalApprovers = workflowDefinitionSortedList(step.ApprovalApprovers)
	return step
}

func workflowDefinitionSortedList(values []string) []string {
	out := slices.Clone(values)
	if out == nil {
		return []string{}
	}
	slices.Sort(out)
	return out
}

func workflowDefinitionJSONEqual(a, b json.RawMessage) bool {
	if len(bytes.TrimSpace(a)) == 0 || bytes.Equal(bytes.TrimSpace(a), []byte("null")) {
		return len(bytes.TrimSpace(b)) == 0 || bytes.Equal(bytes.TrimSpace(b), []byte("null"))
	}
	var left, right any
	if json.Unmarshal(a, &left) != nil || json.Unmarshal(b, &right) != nil {
		return false
	}
	leftOut, errLeft := json.Marshal(left)
	rightOut, errRight := json.Marshal(right)
	return errLeft == nil && errRight == nil && bytes.Equal(leftOut, rightOut)
}
