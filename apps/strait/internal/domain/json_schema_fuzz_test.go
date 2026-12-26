package domain

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// FuzzTOOL110SchemaErrorsNeverEchoValues gives the schema check any schema over a
// payload of secrets: its error names the path that failed, never the value.
func FuzzTOOL110SchemaErrorsNeverEchoValues(f *testing.F) {
	const secret = "s3cr3t-canary-value"
	payload := json.RawMessage(`{"a":"` + secret + `","b":["` + secret + `"],"c":{"d":"` + secret + `"}}`)
	for _, seed := range []string{
		`{}`, `{"type":"object","required":["z"]}`, `{"type":"object","properties":{"a":{"type":"number"}}}`,
		`{"type":"object","properties":{"b":{"type":"array","items":{"type":"integer"}}}}`,
		`{"type":"object","properties":{"c":{"type":"object","properties":{"d":{"type":"boolean"}}}}}`,
		`{"type":"array"}`, `{"type":"null"}`, `{"type":7}`, `{"type":"object","required":[1]}`, `null`, `[]`, `not json`, ``,
		`{"type":"integer"}`, `{"type":"object","required":["a"],"properties":{"a":{"type":"string"},"b":{"type":"integer"}}}`,
		`{"type":"object","properties":{"a":{"type":"string"},"a":{"type":"integer"}}}`,
		`{"properties":{"\u00e9":{"type":"string"}},"type":"object"}`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, schema []byte) {
		if strings.Contains(string(schema), secret) {
			return
		}
		first := ValidateJSONSchema(payload, schema)
		if first != nil {
			assert.NotContains(t, first.Error(), secret)
		}
		// The parsed schema is cached; a second check answers the same.
		assert.Equal(t, first == nil, ValidateJSONSchema(payload, schema) == nil)
	})
}

// FuzzValidateJSONSchemaFrames gives validation arbitrary payloads and schemas,
// covering the raw walker, the decoded fallback and the schema cache.
func FuzzValidateJSONSchemaFrames(f *testing.F) {
	seeds := []struct {
		payload string
		schema  string
	}{
		{`{"items":[{"id":"run-001","attempt":1,"enabled":true},{}]}`, `{"type":"object","required":["items"],"properties":{"items":{"type":"array","items":{"type":"object","required":["id","attempt","enabled"],"properties":{"id":{"type":"string"},"attempt":{"type":"integer"},"enabled":{"type":"boolean"}}}}}}`},
		{`{"a":1,"a":"ok"}`, `{"type":"object","required":["a"],"properties":{"a":{"type":"string"}}}`},
		{`{"a":"ok","\u0061":1}`, `{"type":"object","properties":{"a":{"type":"string"}}}`},
		{`{"日本":"ok","café":1}`, `{"type":"object","required":["日本","café"],"properties":{"日本":{"type":"string"},"café":{"type":"integer"}}}`},
		{`[1,2,3]`, `{"type":"array","items":{"type":"integer"}}`},
		{`1`, `{"type":"integer"}`},
		{`1.0`, `{"type":"integer"}`},
		{`1e2`, `{"type":"integer"}`},
		{`1e999`, `{"type":"number"}`},
		{`{"f":1}`, `{"type":"object","properties":{"f":{"type":"integer"}}}`},
		{`not json`, `{"type":"object"}`},
		{``, `{"type":"null"}`},
		{`{"a":1}`, ``},
	}
	for _, seed := range seeds {
		f.Add([]byte(seed.payload), []byte(seed.schema))
	}
	f.Fuzz(func(t *testing.T, payload, schema []byte) {
		const secret = "s3cr3t-canary-value"
		if strings.Contains(string(payload), secret) || strings.Contains(string(schema), secret) {
			return
		}
		first := ValidateJSONSchema(payload, schema)
		if first != nil {
			assert.NotContains(t, first.Error(), secret)
		}
		assert.Equal(t, first == nil, ValidateJSONSchema(payload, schema) == nil)
	})
}
