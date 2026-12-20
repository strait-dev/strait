package pipelines

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"strait/internal/domain"
)

const (
	// maxRegexPatternLen limits user-supplied regex patterns to prevent
	// catastrophic backtracking with complex patterns.
	maxRegexPatternLen = 1000

	// maxRegexInputLen limits the input string matched against a regex
	// to prevent excessive CPU usage on pathological inputs.
	maxRegexInputLen = 10000

	maxConditionRegexCacheEntries = 128

	// maxConditionJSONDepth bounds how deeply a condition document may nest
	// objects and arrays. Evaluation re-reads each nested document, so cost
	// grows with the square of the depth; a condition within the request body
	// limit could otherwise hold a worker for tens of seconds.
	maxConditionJSONDepth = 128
)

var conditionRegexCache = struct {
	mu       sync.RWMutex
	compiled map[string]*regexp.Regexp
}{
	compiled: make(map[string]*regexp.Regexp),
}

type conditionEnvelope struct {
	Type string `json:"type"`
}

type stepStatusCondition struct {
	Type    string `json:"type"`
	StepRef string `json:"step_ref"`
	Status  string `json:"status"`
}

type compositeCondition struct {
	Type       string            `json:"type"`
	Conditions []json.RawMessage `json:"conditions"`
}

type stepStatusInCondition struct {
	Type     string   `json:"type"`
	StepRef  string   `json:"step_ref"`
	Statuses []string `json:"statuses"`
}

type binaryCondition struct {
	Type  string `json:"type"`
	Left  any    `json:"left"`
	Right any    `json:"right"`
}

type unaryCondition struct {
	Type    string `json:"type"`
	Operand any    `json:"operand"`
}

// EvaluateCondition evaluates a pipeline step condition against current step statuses.
// Returns true if the condition is met and the step should run.
// Returns true if cond is nil or empty (unconditional step).
func EvaluateCondition(cond json.RawMessage, stepStatuses map[string]domain.StepRunStatus) (bool, error) {
	if len(cond) == 0 {
		return true, nil
	}
	if conditionJSONDepth(cond) > maxConditionJSONDepth {
		return false, fmt.Errorf("condition nests deeper than %d levels", maxConditionJSONDepth)
	}
	if !gjson.ValidBytes(cond) {
		var envelope conditionEnvelope
		if err := json.Unmarshal(cond, &envelope); err != nil {
			return false, fmt.Errorf("unmarshal condition envelope: %w", err)
		}
	}
	return evaluateConditionResult(gjson.ParseBytes(cond), stepStatuses)
}

// conditionJSONDepth returns the deepest nesting of objects and arrays in raw
// in one pass, without decoding it. Brackets inside strings do not count.
func conditionJSONDepth(raw []byte) int {
	depth, deepest := 0, 0
	inString, escaped := false, false
	for _, c := range raw {
		if inString {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth > deepest {
				deepest = depth
			}
		case '}', ']':
			depth--
		}
	}
	return deepest
}

func evaluateConditionResult(cond gjson.Result, stepStatuses map[string]domain.StepRunStatus) (bool, error) {
	condType := cond.Get("type").String()
	switch condType {
	case conditionStepStatus:
		return evaluateStepStatusCondition(cond, stepStatuses)
	case conditionStepStatusIn:
		return evaluateStepStatusInCondition(cond, stepStatuses)
	case conditionNot:
		return evaluateNotCondition(cond, stepStatuses)
	case conditionAllOf:
		return evaluateAllOfCondition(cond, stepStatuses)
	case conditionAnyOf:
		return evaluateAnyOfCondition(cond, stepStatuses)
	case "eq", "ne", "gt", conditionGTE, "lt", conditionLTE, conditionContains, "in", conditionRegex:
		return evaluateBinaryCondition(condType, cond, stepStatuses)
	case "exists":
		return evaluateExistsCondition(cond, stepStatuses)
	default:
		return false, fmt.Errorf("unknown condition type: %q", condType)
	}
}

// decodeCondition reads cond into out, naming the condition type when it does not fit. A number keeps the
// text it came in: a float holds no integer above 2^53.
func decodeCondition(cond gjson.Result, condType string, out any) error {
	decoder := json.NewDecoder(strings.NewReader(cond.Raw))
	decoder.UseNumber()
	if err := decoder.Decode(out); err != nil {
		return fmt.Errorf("unmarshal %s condition: %w", condType, err)
	}
	return nil
}

func evaluateStepStatusCondition(cond gjson.Result, stepStatuses map[string]domain.StepRunStatus) (bool, error) {
	stepRefValue := cond.Get("step_ref")
	statusValue := cond.Get("status")
	invalidShape := stepRefValue.Exists() && stepRefValue.Type != gjson.String
	invalidShape = invalidShape || (statusValue.Exists() && statusValue.Type != gjson.String)
	if invalidShape {
		if err := decodeCondition(cond, conditionStepStatus, &stepStatusCondition{}); err != nil {
			return false, err
		}
	}

	stepRef := stepRefValue.Str
	if stepRef == "" {
		return false, errors.New("step_ref is required for step_status condition")
	}
	actualStatus, found := stepStatuses[stepRef]
	if !found {
		return false, fmt.Errorf("step %q not found in statuses", stepRef)
	}
	return actualStatus == domain.StepRunStatus(statusValue.Str), nil
}

func evaluateStepStatusInCondition(cond gjson.Result, stepStatuses map[string]domain.StepRunStatus) (bool, error) {
	stepRefValue := cond.Get("step_ref")
	allowedStatuses := cond.Get("statuses")
	invalidShape := stepRefValue.Exists() && stepRefValue.Type != gjson.String
	invalidShape = invalidShape || (allowedStatuses.Exists() && !allowedStatuses.IsArray())
	if invalidShape {
		if err := decodeCondition(cond, conditionStepStatusIn, &stepStatusInCondition{}); err != nil {
			return false, err
		}
	}

	stepRef := stepRefValue.Str
	if stepRef == "" {
		return false, errors.New("step_ref is required for step_status_in condition")
	}
	actualStatus, found := stepStatuses[stepRef]
	if !found {
		return false, fmt.Errorf("step %q not found in statuses", stepRef)
	}

	var invalidAllowedStatus bool
	var matched bool
	allowedStatuses.ForEach(func(_, status gjson.Result) bool {
		if status.Type != gjson.String {
			invalidAllowedStatus = true
			return false
		}
		if actualStatus == domain.StepRunStatus(status.Str) {
			matched = true
			return false
		}
		return true
	})
	if invalidAllowedStatus {
		if err := decodeCondition(cond, conditionStepStatusIn, &stepStatusInCondition{}); err != nil {
			return false, err
		}
	}
	return matched, nil
}

func evaluateNotCondition(cond gjson.Result, stepStatuses map[string]domain.StepRunStatus) (bool, error) {
	nested := cond.Get("condition")
	if !nested.Exists() {
		return false, errors.New("condition is required for not condition")
	}
	ok, err := evaluateConditionResult(nested, stepStatuses)
	if err != nil {
		return false, err
	}
	return !ok, nil
}

func evaluateAllOfCondition(cond gjson.Result, stepStatuses map[string]domain.StepRunStatus) (bool, error) {
	conditions, err := compositeConditions(cond, conditionAllOf)
	if err != nil {
		return false, err
	}

	var evalErr error
	allMet := true
	conditions.ForEach(func(_, subCondition gjson.Result) bool {
		var ok bool
		ok, evalErr = evaluateConditionResult(subCondition, stepStatuses)
		if evalErr != nil {
			return false
		}
		if !ok {
			allMet = false
			return false
		}
		return true
	})
	if evalErr != nil {
		return false, evalErr
	}
	return allMet, nil
}

func evaluateAnyOfCondition(cond gjson.Result, stepStatuses map[string]domain.StepRunStatus) (bool, error) {
	conditions, err := compositeConditions(cond, conditionAnyOf)
	if err != nil {
		return false, err
	}

	var evalErr error
	var anyMet bool
	conditions.ForEach(func(_, subCondition gjson.Result) bool {
		var ok bool
		ok, evalErr = evaluateConditionResult(subCondition, stepStatuses)
		if evalErr != nil {
			return false
		}
		if ok {
			anyMet = true
			return false
		}
		return true
	})
	if evalErr != nil {
		return false, evalErr
	}
	return anyMet, nil
}

func compositeConditions(cond gjson.Result, condType string) (gjson.Result, error) {
	conditions := cond.Get("conditions")
	if conditions.Exists() && !conditions.IsArray() {
		if err := decodeCondition(cond, condType, &compositeCondition{}); err != nil {
			return gjson.Result{}, err
		}
	}
	return conditions, nil
}

func evaluateBinaryCondition(
	condType string,
	cond gjson.Result,
	stepStatuses map[string]domain.StepRunStatus,
) (bool, error) {
	if handled, ok, err := evaluateFastStringBinaryCondition(condType, cond, stepStatuses); ok || err != nil {
		return handled, err
	}

	var c binaryCondition
	if err := decodeCondition(cond, condType, &c); err != nil {
		return false, err
	}
	left := resolveOperand(c.Left, stepStatuses)
	right := resolveOperand(c.Right, stepStatuses)

	switch condType {
	case "eq":
		return sameValue(left, right), nil
	case "ne":
		return !sameValue(left, right), nil
	case "gt", conditionGTE, "lt", conditionLTE:
		return evaluateNumericCondition(condType, left, right)
	case conditionContains:
		return strings.Contains(operandText(left), operandText(right)), nil
	case "in":
		return evaluateInCondition(left, right)
	case conditionRegex:
		return evaluateRegexCondition(operandText(left), operandText(right))
	default:
		return false, nil
	}
}

func evaluateNumericCondition(condType string, left, right any) (bool, error) {
	order, ok := compareNumberOperands(left, right)
	if !ok {
		return false, errors.New("numeric comparison requires numeric left/right")
	}
	switch condType {
	case "gt":
		return order > 0, nil
	case conditionGTE:
		return order >= 0, nil
	case "lt":
		return order < 0, nil
	default:
		return order <= 0, nil
	}
}

func evaluateInCondition(left, right any) (bool, error) {
	items, ok := right.([]any)
	if !ok {
		return false, errors.New("in requires right operand array")
	}
	for _, item := range items {
		if inItem(left, item) {
			return true, nil
		}
	}
	return false, nil
}

func evaluateRegexCondition(input, pattern string) (bool, error) {
	if len(pattern) > maxRegexPatternLen {
		return false, fmt.Errorf("regex pattern exceeds maximum length of %d characters", maxRegexPatternLen)
	}
	if len(input) > maxRegexInputLen {
		return false, fmt.Errorf("regex input exceeds maximum length of %d characters", maxRegexInputLen)
	}
	re, err := cachedConditionRegex(pattern)
	if err != nil {
		return false, fmt.Errorf("invalid regex: %w", err)
	}
	return re.MatchString(input), nil
}

func evaluateExistsCondition(cond gjson.Result, stepStatuses map[string]domain.StepRunStatus) (bool, error) {
	var c unaryCondition
	if err := decodeCondition(cond, "exists", &c); err != nil {
		return false, err
	}
	v := resolveOperand(c.Operand, stepStatuses)
	return fmt.Sprint(v) != "", nil
}

// evaluateFastStringBinaryCondition compares scalar operands without decoding the condition,
// keeping a number as the document spells it. Two numbers are equal by value, whatever their spelling. It
// reports false for what it cannot compare.
func evaluateFastStringBinaryCondition(
	condType string,
	cond gjson.Result,
	stepStatuses map[string]domain.StepRunStatus,
) (matched, handled bool, evalErr error) {
	switch condType {
	case "eq", "ne", conditionContains, conditionRegex:
	default:
		return false, false, nil
	}

	left, leftNumber, ok := conditionOperandString(cond.Get("left"), stepStatuses)
	if !ok {
		return false, false, nil
	}
	right, rightNumber, ok := conditionOperandString(cond.Get("right"), stepStatuses)
	if !ok {
		return false, false, nil
	}
	same := func() bool {
		if leftNumber && rightNumber {
			order, _ := compareNumbers(left, right)
			return order == 0
		}
		return left == right
	}

	switch condType {
	case "eq":
		return same(), true, nil
	case "ne":
		return !same(), true, nil
	case conditionContains:
		return strings.Contains(left, right), true, nil
	default:
		matched, err := evaluateRegexCondition(left, right)
		return matched, true, err
	}
}

// conditionOperandString is the text of a scalar operand, and whether the operand is a number.
func conditionOperandString(result gjson.Result, stepStatuses map[string]domain.StepRunStatus) (text string, number, ok bool) {
	if !result.Exists() {
		return "", false, false
	}
	if result.Type == gjson.JSON {
		if !result.IsObject() {
			return "", false, false
		}
		if stepRef := result.Get("step_ref"); stepRef.Type == gjson.String {
			// A step with no status compares as the empty string.
			return string(stepStatuses[stepRef.Str]), false, true
		}
		if result = result.Get("value"); !result.Exists() {
			return "", false, false
		}
	}
	text, ok = scalarOperandString(result)
	return text, result.Type == gjson.Number, ok
}

// scalarOperandString spells a scalar the way the document does. It reports
// false for an object or an array.
func scalarOperandString(value gjson.Result) (string, bool) {
	switch value.Type {
	case gjson.Null:
		return "", true
	case gjson.String:
		return value.Str, true
	case gjson.Number, gjson.True, gjson.False:
		return value.Raw, true
	case gjson.JSON:
		return "", false
	}
	return "", false
}

func cachedConditionRegex(pattern string) (*regexp.Regexp, error) {
	conditionRegexCache.mu.RLock()
	re := conditionRegexCache.compiled[pattern]
	conditionRegexCache.mu.RUnlock()
	if re != nil {
		return re, nil
	}

	compiled, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}

	conditionRegexCache.mu.Lock()
	if existing := conditionRegexCache.compiled[pattern]; existing != nil {
		conditionRegexCache.mu.Unlock()
		return existing, nil
	}
	if len(conditionRegexCache.compiled) >= maxConditionRegexCacheEntries {
		conditionRegexCache.compiled = make(map[string]*regexp.Regexp)
	}
	conditionRegexCache.compiled[pattern] = compiled
	conditionRegexCache.mu.Unlock()

	return compiled, nil
}

func resolveOperand(v any, stepStatuses map[string]domain.StepRunStatus) any {
	obj, ok := v.(map[string]any)
	if !ok {
		return v
	}
	if stepRef, ok := obj["step_ref"].(string); ok {
		if status, found := stepStatuses[stepRef]; found {
			return string(status)
		}
		return ""
	}
	if val, ok := obj["value"]; ok {
		return val
	}
	return v
}

// compareNumberOperands compares two operands by value. It reports false when one of them is not a number.
func compareNumberOperands(left, right any) (order int, ok bool) {
	l, leftOK := left.(json.Number)
	r, rightOK := right.(json.Number)
	if !leftOK || !rightOK {
		return 0, false
	}
	return compareNumbers(l.String(), r.String())
}

// sameValue compares two operands, the numbers in them by value and everything else by its text.
func sameValue(left, right any) bool {
	if order, ok := compareNumberOperands(left, right); ok {
		return order == 0
	}
	switch l := left.(type) {
	case []any:
		if r, ok := right.([]any); ok {
			return slices.EqualFunc(l, r, sameValue)
		}
	case map[string]any:
		if r, ok := right.(map[string]any); ok {
			return maps.EqualFunc(l, r, sameValue)
		}
	}
	return operandText(left) == operandText(right)
}

// inItem reports whether an item of a list is the operand. A text that spells a number is that number.
func inItem(operand, item any) bool {
	if order, ok := compareNumbers(numberText(operand), numberText(item)); ok {
		_, operandIsText := operand.(string)
		_, itemIsText := item.(string)
		if !operandIsText || !itemIsText {
			return order == 0
		}
	}
	return sameValue(operand, item)
}

// numberText is the text of a number or of a string, and nothing for any other value.
func numberText(v any) string {
	switch text := v.(type) {
	case json.Number:
		return text.String()
	case string:
		return text
	default:
		return ""
	}
}

// operandText is the text of an operand. A number in a list or an object reads as a float does, so that
// 1.0 is 1, unless no float holds it.
func operandText(v any) string {
	if number, ok := v.(json.Number); ok {
		return number.String()
	}
	return fmt.Sprint(withFloats(v))
}

func withFloats(v any) any {
	switch value := v.(type) {
	case json.Number:
		if f, err := value.Float64(); err == nil {
			return f
		}
	case []any:
		return lo.Map(value, func(item any, _ int) any { return withFloats(item) })
	case map[string]any:
		return lo.MapValues(value, func(item any, _ string) any { return withFloats(item) })
	}
	return v
}
