package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var glossaryFailureReasons = []FailureReason{
	"job_error", "system_error", "crash", "non_retryable", "unreachable", "code_changed",
}

func requireReasonProblem(t *testing.T, err error, problem FailureReasonProblem) {
	t.Helper()
	var invalid *InvalidFailureReasonError
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, problem, invalid.Problem)
}

func TestDOM063_ParseEveryFailureReason(t *testing.T) {
	t.Parallel()
	assert.ElementsMatch(t, glossaryFailureReasons, FailureReasons())
	for _, want := range glossaryFailureReasons {
		got, err := ParseFailureReason(string(want))
		require.NoError(t, err)
		assert.Equal(t, want, got)

		var scanned FailureReason
		require.NoError(t, scanned.Scan(string(want)))
		assert.Equal(t, want, scanned)

		value, err := want.Value()
		require.NoError(t, err)
		assert.Equal(t, string(want), value)
	}
	for _, raw := range []string{"", "JOB_ERROR", "job_error ", "error", "\x00"} {
		_, err := ParseFailureReason(raw)
		requireUnknownValue(t, err, "failure_reason")
	}

	// No reason is NULL in both directions.
	value, err := FailureReasonNone.Value()
	require.NoError(t, err)
	assert.Nil(t, value)
	scanned := FailureReasonCrash
	require.NoError(t, scanned.Scan(nil))
	assert.Equal(t, FailureReasonNone, scanned)
}

func TestDOM064_FailedAndDeadLetterNeedAReason(t *testing.T) {
	t.Parallel()
	for _, state := range []RunStateName{RunStateFailed, RunStateDeadLetter} {
		requireReasonProblem(t, CheckRunFailureReason(state, FailureReasonNone), FailureReasonRequired)
		require.NoError(t, CheckRunFailureReason(state, FailureReasonJobError))
		requireUnknownValue(t, CheckRunFailureReason(state, "oom"), "failure_reason")
	}
}

func TestDOM065_OtherStatesForbidAReason(t *testing.T) {
	t.Parallel()
	others := 0
	for _, state := range glossaryRunStates {
		if state == RunStateFailed || state == RunStateDeadLetter {
			continue
		}
		others++
		require.NoError(t, CheckRunFailureReason(state, FailureReasonNone))
		for _, reason := range glossaryFailureReasons {
			requireReasonProblem(t, CheckRunFailureReason(state, reason), FailureReasonForbidden)
		}
	}
	assert.Equal(t, 9, others)
}

func TestDOM066_CodeChangedGoesToDeadLetterOnly(t *testing.T) {
	t.Parallel()
	requireReasonProblem(t, CheckRunFailureReason(RunStateFailed, FailureReasonCodeChanged), FailureReasonNotAllowed)
	require.NoError(t, CheckRunFailureReason(RunStateDeadLetter, FailureReasonCodeChanged))

	_, err := TransitionRun(RunStateRunning, RunStateFailed, FailureReasonCodeChanged)
	requireReasonProblem(t, err, FailureReasonNotAllowed)
}

func TestDOM067_NeverRetry(t *testing.T) {
	t.Parallel()
	never := map[FailureReason]bool{FailureReasonNonRetryable: true, FailureReasonCodeChanged: true}
	for _, reason := range glossaryFailureReasons {
		assert.Equal(t, never[reason], reason.NeverRetry(), "reason %s", reason)
	}
}

func TestDOM068_StepFailureReason(t *testing.T) {
	t.Parallel()
	for _, reason := range glossaryFailureReasons {
		require.NoError(t, CheckStepFailureReason(StepStateFailed, reason), "reason %s", reason)
		for _, state := range []StepState{StepStateRunning, StepStateWaiting, StepStateCompleted} {
			requireReasonProblem(t, CheckStepFailureReason(state, reason), FailureReasonForbidden)
		}
	}
	requireReasonProblem(t, CheckStepFailureReason(StepStateFailed, FailureReasonNone), FailureReasonRequired)
	requireUnknownValue(t, CheckStepFailureReason("skipped", FailureReasonNone), "step_state")
}

func TestDOM069_RetiredErrorClassesAreNotReasons(t *testing.T) {
	t.Parallel()
	for _, class := range []string{
		ErrorClassRateLimited, ErrorClassAuth, ErrorClassClient, ErrorClassServer, ErrorClassTransient,
		ErrorClassTimeout, ErrorClassOOM, ErrorClassConnection, ErrorClassBudget, ErrorClassUnknown,
	} {
		_, err := ParseFailureReason(class)
		requireUnknownValue(t, err, "failure_reason")

		var scanned FailureReason
		requireUnknownValue(t, scanned.Scan(class), "failure_reason")

		_, err = FailureReason(class).Value()
		requireUnknownValue(t, err, "failure_reason")
	}
}
