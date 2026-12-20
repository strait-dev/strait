package rest

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// secPatternWithin fails the test when fn does not return within limit.
func secPatternWithin(t *testing.T, limit time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("validation did not finish within %s", limit)
	}
}

// TestSecuritySchemaPatterns pins how the payload schema validator treats
// pathological schemas: it checks types, required fields, and nesting, and it
// never compiles a pattern from a schema.
func TestSecuritySchemaPatterns(t *testing.T) {
	t.Parallel()

	t.Run("SEC-075 a pattern keyword in a schema is not compiled or run", func(t *testing.T) {
		t.Parallel()

		schema := json.RawMessage(`{"type":"object","properties":{"v":{"type":"string","pattern":"(a+)+$","minLength":1,"format":"regex"}}}`)
		payload := json.RawMessage(fmt.Sprintf(`{"v":%q}`, strings.Repeat("a", 1_000_000)+"!"))
		secPatternWithin(t, 2*time.Second, func() {
			assert.NoError(t, validatePayloadAgainstSchema(payload, schema))
		})
	})

	t.Run("SEC-075 a schema that references itself does not recurse", func(t *testing.T) {
		t.Parallel()

		for _, schema := range []string{
			`{"type":"object","properties":{"a":{"$ref":"#"}}}`,
			`{"$ref":"#","type":"object"}`,
			`{"type":"object","properties":{"a":{"$ref":"#/properties/a"}}}`,
			`{"$defs":{"x":{"$ref":"#/$defs/x"}},"type":"object","properties":{"a":{"$ref":"#/$defs/x"}}}`,
		} {
			secPatternWithin(t, 2*time.Second, func() {
				assert.NoError(t, validatePayloadAgainstSchema(json.RawMessage(`{"a":{"a":{"a":1}}}`), json.RawMessage(schema)), schema)
			})
		}
	})

	t.Run("SEC-075 a schema nested past the depth cap is refused", func(t *testing.T) {
		t.Parallel()

		depth := maxSchemaDepth + 8
		schema := strings.Repeat(`{"type":"object","properties":{"a":`, depth) + `{"type":"string"}` + strings.Repeat(`}}`, depth)
		payload := strings.Repeat(`{"a":`, depth) + `"x"` + strings.Repeat(`}`, depth)
		secPatternWithin(t, 2*time.Second, func() {
			err := validatePayloadAgainstSchema(json.RawMessage(payload), json.RawMessage(schema))
			assert.ErrorContains(t, err, "nesting depth")
		})
	})

	t.Run("SEC-075 a wide schema and a wide payload validate in bounded time", func(t *testing.T) {
		t.Parallel()

		const width = 20000
		props := make([]string, width)
		fields := make([]string, width)
		for i := range props {
			props[i] = fmt.Sprintf(`"k%d":{"type":"integer"}`, i)
			fields[i] = fmt.Sprintf(`"k%d":%d`, i, i)
		}
		schema := `{"type":"object","properties":{` + strings.Join(props, ",") + `}}`
		payload := `{` + strings.Join(fields, ",") + `}`
		secPatternWithin(t, 5*time.Second, func() {
			assert.NoError(t, validatePayloadAgainstSchema(json.RawMessage(payload), json.RawMessage(schema)))
		})
	})

	t.Run("SEC-075 a payload nested far past the schema depth is read in bounded time", func(t *testing.T) {
		t.Parallel()

		schema := json.RawMessage(`{"type":"object"}`)
		payload := json.RawMessage(strings.Repeat(`{"a":`, 100_000) + `1` + strings.Repeat(`}`, 100_000))
		secPatternWithin(t, 5*time.Second, func() {
			assert.Error(t, validatePayloadAgainstSchema(payload, schema), "the JSON decoder refuses nesting past its limit")
		})
	})
}
