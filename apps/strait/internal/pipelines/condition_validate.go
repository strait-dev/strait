package pipelines

import (
	"bytes"
	"errors"
	"fmt"
	"regexp"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"strait/internal/domain"
)

// conditionStatuses are the statuses a condition can compare a step with.
var conditionStatuses = []domain.StepRunStatus{
	domain.StepPending, domain.StepWaiting, domain.StepRunning, domain.StepCompleted,
	domain.StepFailed, domain.StepSkipped, domain.StepCanceled,
}

// ValidateConditions returns why a condition of the steps can never be evaluated: an operator or a step
// that is not there, or an operand of the wrong kind. What the status of a step will be is only known in a
// run. Conditions are not rendered, so a template in one would be compared as plain text.
func ValidateConditions(steps []domain.PipelineStep) error {
	refs := lo.SliceToMap(steps, func(step domain.PipelineStep) (string, struct{}) { return step.StepRef, struct{}{} })
	for i := range steps {
		raw := steps[i].Condition
		if len(raw) == 0 {
			continue
		}
		if err := validateConditionDocument(raw, refs); err != nil {
			return fmt.Errorf("condition of step %q: %w", steps[i].StepRef, err)
		}
	}
	return nil
}

func validateConditionDocument(raw []byte, refs map[string]struct{}) error {
	if conditionJSONDepth(raw) > maxConditionJSONDepth {
		return fmt.Errorf("condition nests deeper than %d levels", maxConditionJSONDepth)
	}
	if !gjson.ValidBytes(raw) {
		return errors.New("condition is not valid JSON")
	}
	if bytes.Contains(raw, []byte("{{")) {
		return errors.New("a condition cannot use a template: it can compare values and the status of a step")
	}
	return validateCondition(gjson.ParseBytes(raw), refs)
}

func validateCondition(cond gjson.Result, refs map[string]struct{}) error {
	if !cond.IsObject() {
		return errors.New("condition must be an object")
	}
	condType := cond.Get("type").String()
	switch condType {
	case conditionStepStatus:
		return errors.Join(validateConditionRef(cond.Get("step_ref"), refs), validateConditionStatus(cond.Get("status")))
	case conditionStepStatusIn:
		return errors.Join(validateConditionRef(cond.Get("step_ref"), refs), validateEach(cond, "statuses", validateConditionStatus))
	case conditionNot:
		return validateCondition(cond.Get("condition"), refs)
	case conditionAllOf, conditionAnyOf:
		return validateEach(cond, "conditions", func(nested gjson.Result) error { return validateCondition(nested, refs) })
	case "exists":
		_, _, err := conditionLiteral(cond, "operand", refs)
		return err
	case "eq", "ne", "gt", conditionGTE, "lt", conditionLTE, conditionContains, "in", conditionRegex:
		return validateBinaryCondition(condType, cond, refs)
	default:
		return fmt.Errorf("unknown condition type: %q", condType)
	}
}

// validateEach holds every entry of the array called name to check, and refuses an empty one.
func validateEach(cond gjson.Result, name string, check func(gjson.Result) error) error {
	entries := cond.Get(name)
	if !entries.IsArray() || len(entries.Array()) == 0 {
		return fmt.Errorf("%s requires an array of %s", cond.Get("type").String(), name)
	}
	return errors.Join(lo.Map(entries.Array(), func(entry gjson.Result, _ int) error { return check(entry) })...)
}

func validateBinaryCondition(condType string, cond gjson.Result, refs map[string]struct{}) error {
	left, _, err := conditionLiteral(cond, "left", refs)
	if err != nil {
		return err
	}
	right, rightKnown, err := conditionLiteral(cond, "right", refs)
	if err != nil {
		return err
	}
	switch condType {
	case "gt", conditionGTE, "lt", conditionLTE:
		// The status of a step is a word, so it has no place in a comparison of numbers.
		if left.Type != gjson.Number || right.Type != gjson.Number {
			return fmt.Errorf("%s requires numeric left and right operands: the status of a step is not a number", condType)
		}
	case "in":
		if !rightKnown || !right.IsArray() {
			return errors.New("in requires an array as its right operand")
		}
	case conditionRegex:
		if rightKnown {
			return validateConditionRegex(right.String())
		}
	}
	return nil
}

func validateConditionRegex(pattern string) error {
	if len(pattern) > maxRegexPatternLen {
		return fmt.Errorf("regex pattern exceeds maximum length of %d characters", maxRegexPatternLen)
	}
	if _, err := regexp.Compile(pattern); err != nil {
		return fmt.Errorf("invalid regex: %w", err)
	}
	return nil
}

// conditionLiteral reads the operand called name. known is false for the status of a step.
func conditionLiteral(cond gjson.Result, name string, refs map[string]struct{}) (value gjson.Result, known bool, err error) {
	operand := cond.Get(name)
	if !operand.Exists() {
		return operand, false, fmt.Errorf("%s requires %s", cond.Get("type").String(), name)
	}
	if operand.IsObject() {
		if ref := operand.Get("step_ref"); ref.Type == gjson.String {
			return operand, false, validateConditionRef(ref, refs)
		}
		if inner := operand.Get("value"); inner.Exists() {
			operand = inner
		}
	}
	return operand, true, nil
}

// conditionStepRefs returns the steps a condition reads the status of, at any depth.
func conditionStepRefs(raw []byte) []string {
	if len(raw) == 0 {
		return nil
	}
	var refs []string
	addRef := func(of gjson.Result) {
		if ref := of.Get("step_ref"); ref.Type == gjson.String {
			refs = append(refs, ref.Str)
		}
	}
	var read func(cond gjson.Result)
	read = func(cond gjson.Result) {
		switch cond.Get("type").String() {
		case conditionStepStatus, conditionStepStatusIn:
			addRef(cond)
		case conditionNot:
			read(cond.Get("condition"))
		case conditionAllOf, conditionAnyOf:
			for _, nested := range cond.Get("conditions").Array() {
				read(nested)
			}
		default:
			addRef(cond.Get("operand"))
			addRef(cond.Get("left"))
			addRef(cond.Get("right"))
		}
	}
	read(gjson.ParseBytes(raw))
	return refs
}

func validateConditionRef(ref gjson.Result, refs map[string]struct{}) error {
	if ref.Type != gjson.String || ref.Str == "" {
		return errors.New("condition requires a step_ref")
	}
	if _, found := refs[ref.Str]; !found {
		return fmt.Errorf("condition names step %q, which the pipeline does not have", ref.Str)
	}
	return nil
}

func validateConditionStatus(status gjson.Result) error {
	if status.Type == gjson.String && lo.Contains(conditionStatuses, domain.StepRunStatus(status.Str)) {
		return nil
	}
	return fmt.Errorf("condition names no step status: %s", status.Raw)
}
