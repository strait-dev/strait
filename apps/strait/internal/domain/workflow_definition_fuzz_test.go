package domain

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"
)

// FuzzNewWorkflowDefinition checks any workflow of a registration, over HTTP or from a worker, whose strings no
// decoder cleaned. An accepted definition is one the registration statement can write: its text has no NUL and is
// UTF-8, and its schema and retry policy are JSON (both columns are json).
func FuzzNewWorkflowDefinition(f *testing.F) {
	const row = "PROTO-035"
	f.Add("checkout", "Checkout", "Takes payment", []byte(`{"type":"object","properties":{"id":{"type":"string"}}}`), []byte(`{"max_attempts":3}`), int64(0), int64(0), int64(0))
	f.Add("a", "", "line\nbreak", []byte(`{"$ref":"http://x"}`), []byte(`{"backoff":"exponential"}`), int64(1000), int64(60000), int64(-1))
	f.Add("a", "b", "nul\x00", []byte(`{"type":"string"}`), []byte(`{"max_attempts":2}`), int64(0), int64(0), int64(0))
	f.Add("a", "b", "c", []byte("{\"\xff\":{}}"), []byte("{\"backoff\":\"\xfe\"}"), int64(0), int64(0), int64(0))
	f.Add("a", "b", "c", []byte(`{"type":"string","pattern":"("}`), []byte(`[]`), int64(1), int64(1), int64(1))
	f.Add("x", "y", "\xff", []byte(strings.Repeat(`{"not":`, 200)+`{}`+strings.Repeat(`}`, 200)), []byte(`{"max_attempts":1e999}`), int64(0), int64(0), int64(0))
	f.Fuzz(func(t *testing.T, slug, name, description string, schema, retry []byte, budget, timeout, runTimeout int64) {
		def, err := NewWorkflowDefinition("workflows[0]", &WorkflowDefinitionInput{
			Slug: slug, Name: name, Description: description, InputSchema: schema, Retry: retry,
			BudgetMS: budget, TimeoutMS: timeout, RunTimeoutMS: runTimeout,
		})
		if err != nil {
			return
		}
		for field, text := range map[string]string{"slug": slug, "name": def.Name, "description": def.Description} {
			if !utf8.ValidString(text) || strings.ContainsRune(text, 0) {
				t.Fatalf("%s: the %s %q of an accepted definition cannot be stored", row, field, text)
			}
		}
		for field, value := range map[string]json.RawMessage{"input_schema": def.InputSchema, "retry": def.Retry} {
			if len(value) > 0 && (!utf8.Valid(value) || !json.Valid(value)) {
				t.Fatalf("%s: the %s %q of an accepted definition is no JSON", row, field, value)
			}
		}
		if def.MaxAttempts < 1 {
			t.Fatalf("%s: an accepted definition has %d attempts", row, def.MaxAttempts)
		}
		// The schema compiles once more for each trigger: it must check an input and not fail inside.
		_ = CheckWorkflowInput(def.InputSchema, json.RawMessage(`{"id":"x"}`))
	})
}

// FuzzCheckWorkflowInput checks any input of a trigger against any schema a registration accepted.
func FuzzCheckWorkflowInput(f *testing.F) {
	const row = "PROTO-035"
	f.Add([]byte(`{"type":"object","required":["id"],"properties":{"id":{"type":"integer","maximum":10}}}`), []byte(`{"id":9007199254740993}`))
	f.Add([]byte(`{"type":"string","maxLength":3}`), []byte(`"\ud800\ud800"`))
	f.Add([]byte(`{"type":"array","items":{"type":"number"}}`), []byte(`[1e999,-0,NaN]`))
	f.Add([]byte(`{}`), []byte(strings.Repeat("[", 10000)))
	f.Fuzz(func(t *testing.T, schema, input []byte) {
		def, err := NewWorkflowDefinition("workflows[0]", &WorkflowDefinitionInput{Slug: "w", InputSchema: schema})
		if err != nil {
			return
		}
		err = CheckWorkflowInput(def.InputSchema, input)
		if err != nil && !strings.Contains(err.Error(), ErrWorkflowInputInvalid.Error()) && !strings.HasPrefix(err.Error(), "check workflow input") {
			t.Fatalf("%s: an input is refused with an error of no kind: %v", row, err)
		}
	})
}
