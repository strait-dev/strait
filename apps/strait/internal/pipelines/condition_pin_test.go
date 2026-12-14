package pipelines

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestConditionSameAtAnyNesting_PIPE207 pins that a condition gives the same answer and the same
// error text alone as inside a composite condition.
func TestConditionSameAtAnyNesting_PIPE207(t *testing.T) {
	t.Parallel()

	statuses := map[string]domain.StepRunStatus{"a": domain.StepCompleted, "b": domain.StepFailed}
	for _, tc := range []struct {
		cond string
		want bool
		err  string
	}{
		{cond: `{"type":"step_status","step_ref":"a","status":"completed"}`, want: true},
		{cond: `{"type":"step_status","step_ref":"a","status":"failed"}`},
		{cond: `{"type":"step_status","status":"failed"}`, err: "step_ref is required for step_status condition"},
		{cond: `{"type":"step_status","step_ref":"z"}`, err: `step "z" not found in statuses`},
		{cond: `{"type":"step_status","step_ref":1}`, err: "unmarshal step_status condition: "},
		{cond: `{"type":"step_status_in","step_ref":"b","statuses":["completed","failed"]}`, want: true},
		{cond: `{"type":"step_status_in","step_ref":"b","statuses":"failed"}`, err: "unmarshal step_status_in condition: "},
		{cond: `{"type":"step_status_in","step_ref":"b","statuses":[1]}`, err: "unmarshal step_status_in condition: "},
		{cond: `{"type":"step_status_in","statuses":[]}`, err: "step_ref is required for step_status_in condition"},
		{cond: `{"type":"not","condition":{"type":"step_status","step_ref":"a","status":"failed"}}`, want: true},
		{cond: `{"type":"not"}`, err: "condition is required for not condition"},
		{cond: `{"type":"all_of","conditions":[]}`, want: true},
		{cond: `{"type":"all_of","conditions":1}`, err: "unmarshal all_of condition: "},
		{cond: `{"type":"any_of","conditions":[]}`},
		{cond: `{"type":"any_of","conditions":{}}`, err: "unmarshal any_of condition: "},
		{cond: `{"type":"eq","left":{"step_ref":"a"},"right":"completed"}`, want: true},
		{cond: `{"type":"eq","left":1.50,"right":1.5}`},
		{cond: `{"type":"eq","left":[1.50],"right":[1.5]}`, want: true},
		{cond: `{"type":"ne","left":null,"right":{"step_ref":"z"}}`},
		{cond: `{"type":"contains","left":{"value":"abc"},"right":"b"}`, want: true},
		{cond: `{"type":"gte","left":2,"right":{"value":2}}`, want: true},
		{cond: `{"type":"gt","left":"2","right":1}`, err: "numeric comparison requires numeric left/right"},
		{cond: `{"type":"lt","left":1e999,"right":1}`, err: "unmarshal lt condition: "},
		{cond: `{"type":"in","left":"x","right":["y","x"]}`, want: true},
		{cond: `{"type":"in","left":"x","right":"x"}`, err: "in requires right operand array"},
		{cond: `{"type":"regex","left":"abc","right":"^a"}`, want: true},
		{cond: `{"type":"regex","left":"abc","right":"("}`, err: "invalid regex: "},
		{cond: `{"type":"regex","left":["abc"],"right":"("}`, err: "invalid regex: "},
		{cond: `{"type":"regex","left":"a","right":"` + strings.Repeat("a", maxRegexPatternLen+1) + `"}`, err: "regex pattern exceeds maximum length of 1000 characters"},
		{cond: `{"type":"regex","left":"` + strings.Repeat("a", maxRegexInputLen+1) + `","right":"a"}`, err: "regex input exceeds maximum length of 10000 characters"},
		{cond: `{"type":"exists","operand":{"step_ref":"a"}}`, want: true},
		{cond: `{"type":"exists","operand":""}`},
		{cond: `{"type":"nope"}`, err: `unknown condition type: "nope"`},
		{cond: `{"step_ref":"a"}`, err: `unknown condition type: ""`},
		{cond: `[]`, err: `unknown condition type: ""`},
	} {
		for form, cond := range map[string]string{
			"alone":  tc.cond,
			"nested": `{"type":"all_of","conditions":[` + tc.cond + `]}`,
		} {
			got, err := EvaluateCondition(json.RawMessage(cond), statuses)
			name := form + " " + tc.cond[:min(len(tc.cond), 120)]
			switch {
			case tc.err == "":
				require.NoError(t, err, name)
				assert.Equal(t, tc.want, got, name)
			case strings.HasSuffix(tc.err, ": "):
				// The rest of the text is the decoder's own.
				require.Error(t, err, name)
				assert.True(t, strings.HasPrefix(err.Error(), tc.err), "%s: %v", name, err)
			default:
				require.EqualError(t, err, tc.err, name)
			}
		}
	}

	_, err := EvaluateCondition(json.RawMessage(`{"type":`), statuses)
	require.Error(t, err)
	assert.True(t, strings.HasPrefix(err.Error(), "unmarshal condition envelope: "), err.Error())
}
