package api

import (
	"bytes"
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"strait/internal/domain"
)

// pipelineDefinitionUnchanged reports whether an edit leaves the pipeline
// definition exactly as it was, so the save can return the existing version
// instead of cutting a new one. Anything it cannot prove equal counts as a
// change, which keeps the old behavior of writing a new version.
func pipelineDefinitionUnchanged(before, after *domain.Pipeline, requestedSteps *[]pipelineStepRequest, candidate, existing []domain.PipelineStep) bool {
	if pipelineSettings(before) != pipelineSettings(after) || !maps.Equal(before.Tags, after.Tags) {
		return false
	}
	if requestedSteps == nil {
		return true
	}
	if len(candidate) != len(existing) {
		return false
	}
	existingByRef := make(map[string]*domain.PipelineStep, len(existing))
	for i := range existing {
		existingByRef[existing[i].StepRef] = &existing[i]
	}
	for i := range candidate {
		current, ok := existingByRef[candidate[i].StepRef]
		if !ok || !pipelineStepDefinitionEqual(&candidate[i], current) {
			return false
		}
	}
	return true
}

// pipelineSettings are the fields of a pipeline that a new version records, tags
// aside, in a form that compares.
func pipelineSettings(wf *domain.Pipeline) [13]any {
	return [13]any{
		wf.Name, wf.Slug, wf.Description, wf.Enabled, wf.TimeoutSecs, wf.MaxConcurrentRuns, wf.MaxParallelSteps,
		wf.Cron, wf.CronTimezone, wf.CronOverlapPolicy, wf.UndoOnFailure, wf.VersionPolicy, wf.BackwardsCompatible,
	}
}

// pipelineStepDefinitionEqual compares the fields a caller defines. Identity
// and timestamps are ignored, empty and missing lists are the same, and JSON
// fields are compared by value so jsonb re-formatting is not a change.
func pipelineStepDefinitionEqual(left, right *domain.PipelineStep) bool {
	a, b := normalizedPipelineStepDefinition(left), normalizedPipelineStepDefinition(right)
	rawFields := [][2]json.RawMessage{
		{a.Condition, b.Condition},
		{a.Payload, b.Payload},
		{a.StageNotifications, b.StageNotifications},
		{a.EventFilterExpr, b.EventFilterExpr},
	}
	for _, pair := range rawFields {
		if !pipelineDefinitionJSONEqual(pair[0], pair[1]) {
			return false
		}
	}
	a.Condition, b.Condition = nil, nil
	a.Payload, b.Payload = nil, nil
	a.StageNotifications, b.StageNotifications = nil, nil
	a.EventFilterExpr, b.EventFilterExpr = nil, nil

	leftOut, errLeft := json.Marshal(a)
	rightOut, errRight := json.Marshal(b)
	return errLeft == nil && errRight == nil && bytes.Equal(leftOut, rightOut)
}

// normalizedPipelineStepDefinition returns a normalized copy of in.
func normalizedPipelineStepDefinition(in *domain.PipelineStep) domain.PipelineStep {
	step := *in
	step.ID = ""
	step.PipelineID = ""
	step.CreatedAt = time.Time{}
	// The store fills these on insert, so a request that omits them matches a
	// stored step that carries the default.
	defaults := domain.NewPipelineStepDefaults()
	step.StepType = cmp.Or(step.StepType, defaults.StepType)
	step.OnFailure = cmp.Or(step.OnFailure, defaults.OnFailure)
	step.RetryBackoff = cmp.Or(step.RetryBackoff, defaults.RetryBackoff)
	step.ResourceClass = cmp.Or(step.ResourceClass, defaults.ResourceClass)
	step.DependsOn = pipelineDefinitionSortedList(step.DependsOn)
	step.ApprovalApprovers = pipelineDefinitionSortedList(step.ApprovalApprovers)
	return step
}

func pipelineDefinitionSortedList(values []string) []string {
	out := slices.Clone(values)
	if out == nil {
		return []string{}
	}
	slices.Sort(out)
	return out
}

func pipelineDefinitionJSONEqual(a, b json.RawMessage) bool {
	if len(bytes.TrimSpace(a)) == 0 || bytes.Equal(bytes.TrimSpace(a), []byte("null")) {
		return len(bytes.TrimSpace(b)) == 0 || bytes.Equal(bytes.TrimSpace(b), []byte("null"))
	}
	left, errLeft := comparableJSON(a)
	right, errRight := comparableJSON(b)
	return errLeft == nil && errRight == nil && bytes.Equal(left, right)
}

// comparableJSON encodes a document so that equal values have equal bytes. A number is compared by every
// digit, however it is spelled: a float64 would take two large ids for one.
func comparableJSON(raw json.RawMessage) ([]byte, error) {
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return json.Marshal(withPlainNumbers(value))
}

func withPlainNumbers(value any) any {
	switch v := value.(type) {
	case json.Number:
		return plainNumber(v)
	case []any:
		for i := range v {
			v[i] = withPlainNumbers(v[i])
		}
	case map[string]any:
		for key := range v {
			v[key] = withPlainNumbers(v[key])
		}
	}
	return value
}

// plainNumber spells a number as its digits without outer zeros and a power of ten, so 100, 1e2 and
// 100.0 are one spelling.
func plainNumber(n json.Number) json.Number {
	unsigned, negative := strings.CutPrefix(n.String(), "-")
	mantissa, power, hasPower := strings.Cut(strings.ToLower(unsigned), "e")
	exponent := 0
	if hasPower {
		var err error
		if exponent, err = strconv.Atoi(power); err != nil {
			return n
		}
	}
	whole, fraction, _ := strings.Cut(mantissa, ".")
	digits := strings.TrimLeft(whole+fraction, "0")
	exponent -= len(fraction)
	trimmed := strings.TrimRight(digits, "0")
	exponent += len(digits) - len(trimmed)
	if trimmed == "" {
		return "0"
	}
	if negative {
		trimmed = "-" + trimmed
	}
	return json.Number(trimmed + "e" + strconv.Itoa(exponent))
}
