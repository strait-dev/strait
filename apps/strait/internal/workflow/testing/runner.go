package testing

import (
	"fmt"
	"strings"
	"time"
)

// RunTestCase executes a single test case and returns the result.
// In local simulation mode, this evaluates assertions against simulated
// step statuses without requiring a live Strait instance.
func RunTestCase(tc TestCase, stepStatuses map[string]string, workflowStatus string, stepOutputs map[string]string, totalDuration time.Duration) *TestResult {
	start := time.Now()
	result := &TestResult{
		Name:       tc.Name,
		Passed:     true,
		Assertions: make([]AssertionResult, 0, len(tc.Assertions)),
	}

	for _, a := range tc.Assertions {
		ar := evaluateAssertion(a, stepStatuses, workflowStatus, stepOutputs, totalDuration)
		result.Assertions = append(result.Assertions, ar)
		if !ar.Passed {
			result.Passed = false
		}
	}

	result.DurationMS = time.Since(start).Milliseconds()
	return result
}

func evaluateAssertion(a Assertion, stepStatuses map[string]string, workflowStatus string, stepOutputs map[string]string, totalDuration time.Duration) AssertionResult {
	switch {
	case a.WorkflowStatus != "":
		return workflowStatusResult(a.WorkflowStatus, workflowStatus)
	case a.Step == "":
		return AssertionResult{
			Description: "invalid assertion (no step or workflow_status)",
			Passed:      false,
		}
	case a.Status != "":
		return stepStatusResult(a, stepStatuses[a.Step])
	case a.OutputContains != "":
		return outputContainsResult(a, stepOutputs[a.Step])
	case a.DurationUnder != "":
		return durationUnderResult(a.DurationUnder, totalDuration)
	default:
		return AssertionResult{
			Description: "unknown assertion type",
			Passed:      false,
		}
	}
}

func workflowStatusResult(expected, actual string) AssertionResult {
	return AssertionResult{
		Description: "workflow_status == " + expected,
		Passed:      actual == expected,
		Expected:    expected,
		Actual:      actual,
	}
}

func stepStatusResult(a Assertion, actual string) AssertionResult {
	return AssertionResult{
		Description: fmt.Sprintf("step %q status == %s", a.Step, a.Status),
		Passed:      actual == a.Status,
		Expected:    a.Status,
		Actual:      actual,
	}
}

func outputContainsResult(a Assertion, actual string) AssertionResult {
	return AssertionResult{
		Description: fmt.Sprintf("step %q output contains %q", a.Step, a.OutputContains),
		Passed:      strings.Contains(actual, a.OutputContains),
		Expected:    a.OutputContains,
		Actual:      actual,
	}
}

func durationUnderResult(limit string, total time.Duration) AssertionResult {
	dur, err := time.ParseDuration(limit)
	if err != nil {
		return AssertionResult{
			Description: fmt.Sprintf("duration_under %s (invalid duration)", limit),
			Passed:      false,
			Expected:    limit,
			Actual:      err.Error(),
		}
	}
	return AssertionResult{
		Description: "duration < " + limit,
		Passed:      total < dur,
		Expected:    limit,
		Actual:      total.String(),
	}
}
