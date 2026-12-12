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
