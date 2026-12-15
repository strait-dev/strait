package workflows

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/workers/proto/workerv1"
)

func completed(name, result string) StepWrite {
	return StepWrite{Name: name, Type: "run", State: StepCompleted, Result: json.RawMessage(result)}
}

func codeOf(err *ProtocolError) string {
	if err == nil {
		return ""
	}
	return err.Code
}

// A step name is 1 to 255 characters of printable text; an empty, overlong or control-character name is refused
// before it reaches the journal (WFL-023).
func TestCheckSave_StepNames_WFL023(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]string{
		"charge":                 "",
		"envoyer la facture":     "",
		"":                       CodeBadRequest,
		strings.Repeat("n", 256): CodeBadRequest,
		"bad\nname":              CodeBadRequest,
		strings.Repeat("é", 255): "",
		"\xff":                   CodeBadRequest,
	} {
		err := checkSave(&SaveRequest{Steps: []StepWrite{completed(name, `1`)}})
		assert.Equal(t, want, codeOf(err), "%q", name)
	}
}

// An empty result, null, an empty object and an empty string are saved as they were sent, and nothing else is
// needed to read them back (WFL-018).
func TestCheckSave_EmptyResults_WFL018(t *testing.T) {
	t.Parallel()
	for _, result := range []string{"", "null", "{}", `""`, "[]"} {
		step := completed("s", result)
		if result == "" {
			step.Result = nil
		}
		assert.Nil(t, checkSave(&SaveRequest{Steps: []StepWrite{step}}), result)
	}
}

// A save carries only the states a step is saved in: never a run state, and a running state comes from the server
// only (WFL-029). A wait type is not taken yet, and a save mixes no waits with ended steps.
func TestCheckSave_States_WFL029(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"queued", "dead_letter", StepRunning, "COMPLETED"} {
		step := completed("s", "1")
		step.State = state
		assert.Equal(t, CodeBadRequest, codeOf(checkSave(&SaveRequest{Steps: []StepWrite{step}})), state)
	}
	// A wait is saved as waiting through checkWaitSave; saved as ended, its type is one this server does not take.
	wait := StepWrite{Name: "w", Type: "wait_for_event", State: StepCompleted}
	assert.Equal(t, CodeUnsupportedStepType, codeOf(checkSave(&SaveRequest{Steps: []StepWrite{wait}})))
	failed := StepWrite{Name: "f", Type: "run", State: StepFailed}
	assert.Equal(t, CodeBadRequest, codeOf(checkSave(&SaveRequest{Steps: []StepWrite{failed}})), "a failed step has an error")
	twice := []StepWrite{completed("s", "1"), completed("s", "2")}
	assert.Equal(t, CodeBadRequest, codeOf(checkSave(&SaveRequest{Steps: twice})))
}

// A step result is plain JSON of bounded depth and size; a value in object storage is not taken by this server
// yet, and the call tells the client so with its inline limit (PROTO-035).
func TestCheckSave_JSONHazards_PROTO035(t *testing.T) {
	t.Parallel()
	for name, result := range map[string]string{
		"NaN":     "NaN",
		"deep":    strings.Repeat("[", MaxJSONDepth+1) + strings.Repeat("]", MaxJSONDepth+1),
		"utf8":    "\"\xff\"",
		"too big": `"` + strings.Repeat("a", MaxInlineResult) + `"`,
	} {
		assert.NotEmpty(t, codeOf(checkSave(&SaveRequest{Steps: []StepWrite{completed("s", result)}})), name)
	}
}

// A retry policy is data: the fields of a job's retry policy and max_attempts, nothing else. A policy that is code
// or that has a field this server does not know is refused (WFL-235).
func TestParseRetryPolicy_PolicyAsData_WFL235(t *testing.T) {
	t.Parallel()
	policy, err := parseRetryPolicy(json.RawMessage(`{"max_attempts":5}`))
	require.NoError(t, err)
	assert.Equal(t, 5, policy.MaxAttempts)

	def, err := parseRetryPolicy(nil)
	require.NoError(t, err)
	assert.Positive(t, def.MaxAttempts)

	for _, raw := range []string{
		`{"max_attempts":0}`, `{"max_attempts":101}`, `{"backoff":"function () { return 1 }","extra":1}`,
		`"function(){}"`, `{"on_retry":"x"}`,
	} {
		_, err := parseRetryPolicy(json.RawMessage(raw))
		require.Error(t, err, raw)
	}

	now := time.Unix(1_800_000_000, 0)
	assert.True(t, policy.Next(now, 1, 0, 0.5).Retry(), "the first of five tries is followed by another")
	assert.False(t, policy.Next(now, 5, 0, 0.5).Retry(), "the fifth is the last")
}

// The save of a worker goes through the same checks as one over HTTP: the stream adds no shape of its own.
func TestSaveRequestOf_Stream_WRK144(t *testing.T) {
	t.Parallel()
	met := int32(2)
	no := false
	req := saveRequestOf(&workerv1.StepSave{Met: &met, Seen: 1, Steps: []*workerv1.StepWrite{
		{Name: "charge", Type: "run", State: StepCompleted, ResultJson: []byte(`{"id":1}`)},
		{Name: "send", Type: "run", State: StepFailed, Attempt: 2, Error: &workerv1.StepError{Message: "x", Retry: &no}},
	}})
	require.NotNil(t, req.Met)
	assert.Equal(t, 2, *req.Met)
	assert.Equal(t, 1, req.Seen)
	assert.JSONEq(t, `{"id":1}`, string(req.Steps[0].Result))
	require.NotNil(t, req.Steps[1].Error.Retry)
	assert.False(t, *req.Steps[1].Error.Retry)
	assert.Nil(t, checkSave(req))

	wait := saveRequestOf(&workerv1.StepSave{Steps: []*workerv1.StepWrite{{Name: "s", Type: "run", State: StepCompleted, Wait: &workerv1.StepWait{Event: "e"}}}})
	assert.Equal(t, CodeBadRequest, codeOf(checkSave(wait)), "a wait on a run step is refused")
}
