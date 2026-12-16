package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWFL010_ADefinitionHasOneHashWhateverItsLayout(t *testing.T) {
	t.Parallel()

	compact, err := NewWorkflowDefinition("workflows[0]", &WorkflowDefinitionInput{
		Slug: "order", InputSchema: json.RawMessage(`{"type":"object"}`), Retry: json.RawMessage(`{"max_attempts":5}`),
	})
	require.NoError(t, err)
	spaced, err := NewWorkflowDefinition("workflows[0]", &WorkflowDefinitionInput{
		Slug: "order", InputSchema: json.RawMessage("{ \"type\" : \"object\" }\n"), Retry: json.RawMessage(`{ "max_attempts": 5 }`),
	})
	require.NoError(t, err)
	assert.Equal(t, compact.Hash(), spaced.Hash(), "spaces are not part of a definition")
	assert.Equal(t, "order", compact.Name, "the name defaults to the slug")
	assert.Equal(t, 5, compact.MaxAttempts)

	other := compact
	other.Description = "ships an order"
	assert.NotEqual(t, compact.Hash(), other.Hash())
	longer := compact
	longer.Timeout = time.Minute
	assert.NotEqual(t, compact.Hash(), longer.Hash())
}

func TestWorkflowDefinitionRefusals(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		in    WorkflowDefinitionInput
		field string
	}{
		"an empty slug":              {in: WorkflowDefinitionInput{}, field: "w.slug"},
		"a slug with a control char": {in: WorkflowDefinitionInput{Slug: "a\nb"}, field: "w.slug"},
		"a slug too long":            {in: WorkflowDefinitionInput{Slug: strings.Repeat("a", 256)}, field: "w.slug"},
		"a description too long":     {in: WorkflowDefinitionInput{Slug: "a", Description: strings.Repeat("d", 4097)}, field: "w.description"},
		"an input schema not object": {in: WorkflowDefinitionInput{Slug: "a", InputSchema: json.RawMessage(`[1]`)}, field: "w.input_schema"},
		"an input schema that refers out": {
			in:    WorkflowDefinitionInput{Slug: "a", InputSchema: json.RawMessage(`{"$ref":"https://example.com/s.json"}`)},
			field: "w.input_schema",
		},
		"a retry with an unknown field": {in: WorkflowDefinitionInput{Slug: "a", Retry: json.RawMessage(`{"tries":3}`)}, field: "w.retry"},
		"a retry with no attempt":       {in: WorkflowDefinitionInput{Slug: "a", Retry: json.RawMessage(`{"max_attempts":0}`)}, field: "w.retry.max_attempts"},
		"a budget under a second":       {in: WorkflowDefinitionInput{Slug: "a", BudgetMS: 999}, field: "w.budget_ms"},
		"a timeout over a day":          {in: WorkflowDefinitionInput{Slug: "a", TimeoutMS: 86_400_001}, field: "w.timeout_ms"},
		"a run timeout over 30 days":    {in: WorkflowDefinitionInput{Slug: "a", RunTimeoutMS: 2_592_000_001}, field: "w.run_timeout_ms"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewWorkflowDefinition("w", &tc.in)
			fieldErr, ok := errors.AsType[*WorkflowFieldError](err)
			require.True(t, ok, "got %v", err)
			assert.Equal(t, tc.field, fieldErr.Field)
		})
	}
}

func TestValidCodeVersion(t *testing.T) {
	t.Parallel()

	for _, ok := range []string{"a", "v1.2.3", "9f1c2d3", "registry.example.com/app:1.0@sha256", strings.Repeat("a", 128)} {
		assert.True(t, ValidCodeVersion(ok), ok)
	}
	for _, bad := range []string{"", "-v1", ".x", "v 1", strings.Repeat("a", 129), "v1\n"} {
		assert.False(t, ValidCodeVersion(bad), bad)
	}
}

func TestCheckWorkflowInput(t *testing.T) {
	t.Parallel()

	schema := json.RawMessage(`{"type":"object","required":["order_id"],"properties":{"order_id":{"type":"string"}}}`)
	require.NoError(t, CheckWorkflowInput(nil, json.RawMessage(`[1,2]`)), "no schema takes any input")
	require.NoError(t, CheckWorkflowInput(schema, json.RawMessage(`{"order_id":"o_1"}`)))
	require.ErrorIs(t, CheckWorkflowInput(schema, json.RawMessage(`{"order_id":1}`)), ErrWorkflowInputInvalid)
	require.ErrorIs(t, CheckWorkflowInput(schema, nil), ErrWorkflowInputInvalid, "no input is null, which is not an object")
}
