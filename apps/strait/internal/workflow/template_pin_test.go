package workflow

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTemplateNumberFormatting_PIPE210 pins how a placeholder writes a value. A step payload
// writes the decoded number; an event key writes the number as the pipeline payload spells it.
func TestTemplateNumberFormatting_PIPE210(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		value   string
		whole   string // a payload string that is only the placeholder
		inside  string // a payload string with text around the placeholder
		eventID string // an event key with text around the placeholder
	}{
		{value: `42`, whole: `42`, inside: `"n=42"`, eventID: "n=42"},
		{value: `-7`, whole: `-7`, inside: `"n=-7"`, eventID: "n=-7"},
		{value: `-0`, whole: `-0`, inside: `"n=0"`, eventID: "n=-0"},
		{value: `1.50`, whole: `1.5`, inside: `"n=1.5"`, eventID: "n=1.50"},
		{value: `1e2`, whole: `100`, inside: `"n=100"`, eventID: "n=1e2"},
		{value: `1e21`, whole: `1e+21`, inside: `"n=1e+21"`, eventID: "n=1e21"},
		{value: `0.0000001`, whole: `1e-7`, inside: `"n=1e-07"`, eventID: "n=0.0000001"},
		{value: `1234567.25`, whole: `1234567.25`, inside: `"n=1.23456725e+06"`, eventID: "n=1234567.25"},
		{value: `9007199254740993`, whole: `9007199254740992`, inside: `"n=9007199254740992"`, eventID: "n=9007199254740993"},
		{value: `true`, whole: `true`, inside: `"n=true"`, eventID: "n=true"},
		{value: `false`, whole: `false`, inside: `"n=false"`, eventID: "n=false"},
		{value: `null`, whole: `null`, inside: `"n="`, eventID: "n="},
		{value: `"s"`, whole: `"s"`, inside: `"n=s"`, eventID: "n=s"},
		{value: `{"b": 1.50, "a": 2}`, whole: `{"a":2,"b":1.5}`, inside: `"n={\"a\":2,\"b\":1.5}"`, eventID: `n={"b": 1.50, "a": 2}`},
		{value: `[1.50, 2]`, whole: `[1.5,2]`, inside: `"n=[1.5,2]"`, eventID: "n=[1.50, 2]"},
	} {
		vars := json.RawMessage(`{"v":` + tc.value + `}`)
		got := renderTemplateVars(json.RawMessage(`{"w":"{{v}}","i":"n={{v}}","j":"n={{v}}","u":"{{v}} {{gone}}"}`), vars)

		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(got, &fields), "value %s", tc.value)
		assert.Equal(t, tc.whole, string(fields["w"]), "whole, value %s", tc.value)
		assert.Equal(t, tc.inside, string(fields["i"]), "inside, value %s", tc.value)
		assert.Equal(t, tc.inside, string(fields["j"]), "repeated, value %s", tc.value)
		assert.Contains(t, string(fields["u"]), "{{gone}}", "unknown placeholder, value %s", tc.value)
		assert.Equal(t, tc.eventID, renderStringTemplate("n={{v}}", vars), "event key, value %s", tc.value)
		assert.Equal(t, tc.eventID+";"+tc.eventID+";{{gone}}", renderStringTemplate("n={{v}};n={{v}};{{gone}}", vars), "repeated event key, value %s", tc.value)
	}

	t.Run("an array index resolves in an event key only", func(t *testing.T) {
		t.Parallel()
		vars := json.RawMessage(`{"items":["first"]}`)
		assert.JSONEq(t, `{"p":"{{items.0}}"}`, string(renderTemplateVars(json.RawMessage(`{"p":"{{items.0}}"}`), vars)))
		assert.Equal(t, "first", renderStringTemplate("{{items.0}}", vars))
	})
}
