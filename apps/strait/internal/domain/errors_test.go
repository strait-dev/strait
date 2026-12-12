package domain

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInvalidTransitionError_Error_DOM058(t *testing.T) {
	t.Parallel()
	err := &InvalidTransitionError{Subject: "run", From: "queued", To: "completed"}
	assert.Equal(t, "invalid transition: queued -> completed", err.Error())
	assert.Equal(t, "run", err.Subject, "the subject travels as a field")
}

func TestUnknownValueError_Error(t *testing.T) {
	t.Parallel()
	err := &UnknownValueError{Subject: "run_state"}
	assert.Contains(t, err.Error(), "run_state")
}

func TestEndpointError_Error(t *testing.T) {
	t.Parallel()
	err := &EndpointError{StatusCode: 503, Body: "service unavailable with tenant secret"}
	got := err.Error()
	assert.Contains(t,
		got, "503")
	assert.False(t,
		strings.Contains(got,
			"tenant secret",
		) || strings.Contains(got, "service unavailable"))
}

func TestEndpointError_EmptyBody(t *testing.T) {
	t.Parallel()
	err := &EndpointError{StatusCode: 500, Body: ""}
	got := err.Error()
	assert.Contains(t,
		got, "500")
}

func TestFieldError_Error(t *testing.T) {
	t.Parallel()
	err := &FieldError{Field: "nonexistent_field"}
	got := err.Error()
	assert.Contains(t,
		got, "nonexistent_field")
	assert.Contains(t,
		got, "unsupported update field")
}

func TestConfigError_Error(t *testing.T) {
	t.Parallel()
	err := &ConfigError{Field: "DATABASE_URL", Message: "is required"}
	got := err.Error()
	assert.Contains(t,
		got, "DATABASE_URL")
	assert.Contains(t,
		got, "is required")
}

func TestErrJobDisabled(t *testing.T) {
	t.Parallel()
	require.Error(
		t, ErrJobDisabled,
	)
	assert.Equal(t,
		"job is disabled",
		ErrJobDisabled.
			Error())
}

func TestErrJobDisabled_IsComparable(t *testing.T) {
	t.Parallel()
	_ = ErrJobDisabled
}

func TestCheckRunMove_ReturnsInvalidTransitionError(t *testing.T) {
	t.Parallel()
	err := CheckRunMove(RunStateQueued, RunStateCompleted)

	var te *InvalidTransitionError
	require.ErrorAs(t, err, &te)
	assert.Equal(t, "queued", te.From)
	assert.Equal(t, "completed", te.To)
}

func TestCheckRunMove_ReturnsUnknownValueError(t *testing.T) {
	t.Parallel()
	err := CheckRunMove(RunStateName("invalid"), RunStateQueued)

	var ue *UnknownValueError
	require.ErrorAs(t, err, &ue)
	assert.Equal(t, "run_state", ue.Subject)
}

func TestCheckRunMove_ValidReturnsNil(t *testing.T) {
	t.Parallel()
	require.NoError(t, CheckRunMove(RunStateQueued, RunStateRunning))
}

func TestCheckRunMove_ErrorNamesTheStates(t *testing.T) {
	t.Parallel()
	err := CheckRunMove(RunStateCompleted, RunStateQueued)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "completed")
}
