package pipelines

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTemplateNumberFormatting_PIPE210 pins how a placeholder writes a value: a number is written
// as the pipeline payload spells it, in a step payload and in an event key.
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
		{value: `-0`, whole: `-0`, inside: `"n=-0"`, eventID: "n=-0"},
		{value: `1.50`, whole: `1.50`, inside: `"n=1.50"`, eventID: "n=1.50"},
		{value: `1e2`, whole: `1e2`, inside: `"n=1e2"`, eventID: "n=1e2"},
		{value: `1e21`, whole: `1e21`, inside: `"n=1e21"`, eventID: "n=1e21"},
		{value: `0.0000001`, whole: `0.0000001`, inside: `"n=0.0000001"`, eventID: "n=0.0000001"},
		{value: `1234567.25`, whole: `1234567.25`, inside: `"n=1234567.25"`, eventID: "n=1234567.25"},
		{value: `9007199254740993`, whole: `9007199254740993`, inside: `"n=9007199254740993"`, eventID: "n=9007199254740993"},
		{value: `true`, whole: `true`, inside: `"n=true"`, eventID: "n=true"},
		{value: `false`, whole: `false`, inside: `"n=false"`, eventID: "n=false"},
		{value: `null`, whole: `null`, inside: `"n="`, eventID: "n="},
		{value: `"s"`, whole: `"s"`, inside: `"n=s"`, eventID: "n=s"},
		{value: `{"b": 1.50, "a": 2}`, whole: `{"a":2,"b":1.50}`, inside: `"n={\"a\":2,\"b\":1.50}"`, eventID: `n={"b": 1.50, "a": 2}`},
		{value: `[1.50, 2]`, whole: `[1.50,2]`, inside: `"n=[1.50,2]"`, eventID: "n=[1.50, 2]"},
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

	t.Run("PIPE-220 an array index resolves in a payload as in an event key", func(t *testing.T) {
		t.Parallel()
		vars := json.RawMessage(`{"items":["first",{"id":9007199254740993}]}`)
		got := renderTemplateVars(json.RawMessage(`{"p":"{{items.0}}","q":"id={{items.1.id}}","r":"{{items.2}}","s":"{{items.x}}"}`), vars)
		assert.JSONEq(t, `{"p":"first","q":"id=9007199254740993","r":"{{items.2}}","s":"{{items.x}}"}`, string(got))
		assert.Equal(t, "first", renderStringTemplate("{{items.0}}", vars))
	})
}

// TestStepPayloadKeepsLargeIntegers_PIPE219 holds every way of building a step payload to the
// digits it was given: a float64 holds no integer above 2^53 exactly.
func TestStepPayloadKeepsLargeIntegers_PIPE219(t *testing.T) {
	t.Parallel()

	const id = `9007199254740993`
	big := json.RawMessage(`{"id":` + id + `}`)
	parents := json.RawMessage(`{"a":{"id":` + id + `}}`)

	for name, got := range map[string]json.RawMessage{
		"the trigger payload with parent outputs": mergePayloads(big, nil, parents),
		"the step payload with parent outputs":    mergePayloads(nil, big, parents),
		"both with parent outputs":                mergePayloads(big, json.RawMessage(`{"n":1}`), parents),
		"a rendered step payload":                 renderTemplateVars(json.RawMessage(`{"kept":`+id+`,"id":"{{id}}"}`), big),
	} {
		assert.Equal(t, 2, strings.Count(string(got), id), "%s: %s", name, got)
	}
}
