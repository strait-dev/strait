package domain

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

func TestValidateJSONSchemaAcceptsSupportedSubset(t *testing.T) {
	t.Parallel()

	payload := json.RawMessage(`{
		"items": [
			{"id":"run-001","attempt":1,"enabled":true},
			{"id":"run-002","attempt":2,"enabled":false}
		]
	}`)
	schema := json.RawMessage(`{
		"type":"object",
		"required":["items"],
		"properties":{
			"items":{
				"type":"array",
				"items":{
					"type":"object",
					"required":["id","attempt","enabled"],
					"properties":{
						"id":{"type":"string"},
						"attempt":{"type":"integer"},
						"enabled":{"type":"boolean"}
					}
				}
			}
		}
	}`)
	require.NoError(t, ValidateJSONSchema(payload, schema))

	cases := []struct {
		name    string
		schema  string
		payload string
	}{
		{name: "empty schema accepts invalid payload", schema: ``, payload: `not json`},
		{name: "empty schema accepts whitespace payload", schema: ``, payload: ` `},
		{name: "empty payload with null schema", schema: `{"type":"null"}`, payload: ``},
		{name: "empty payload with object schema", schema: `{}`, payload: ``},
		{name: "string", schema: `{"type":"string"}`, payload: `"x"`},
		{name: "number integer literal", schema: `{"type":"number"}`, payload: `1`},
		{name: "number fraction", schema: `{"type":"number"}`, payload: `1.5`},
		{name: "integer", schema: `{"type":"integer"}`, payload: `1`},
		{name: "boolean true", schema: `{"type":"boolean"}`, payload: `true`},
		{name: "boolean false", schema: `{"type":"boolean"}`, payload: `false`},
		{name: "null", schema: `{"type":"null"}`, payload: `null`},
		{name: "empty object schema", schema: `{}`, payload: `{"anything":[1,2]}`},
		{name: "null schema", schema: `null`, payload: `1`},
		{name: "non string type", schema: `{"type":7}`, payload: `"x"`},
		{name: "unknown type", schema: `{"type":"unknown"}`, payload: `"x"`},
		{name: "array without items schema", schema: `{"type":"array"}`, payload: `[1,"x",{"a":true}]`},
		{name: "non object property schema", schema: `{"type":"object","properties":{"a":7}}`, payload: `{"a":1}`},
		{name: "non object items schema", schema: `{"type":"array","items":7}`, payload: `[1,2]`},
		{name: "non string required item", schema: `{"type":"object","required":[1]}`, payload: `{}`},
		{name: "extra properties ignored", schema: `{"type":"object","properties":{"a":{"type":"string"}}}`, payload: `{"a":"ok","b":1}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(
				t,
				ValidateJSONSchema(json.RawMessage(tc.payload), json.RawMessage(tc.schema)),
			)
		})
	}
}

//nolint:paralleltest // allocation measurement must run alone
func TestValidateJSONSchemaSuccessDoesNotAllocate(t *testing.T) {
	payload := json.RawMessage(`{
		"items": [
			{"id":"run-001","attempt":1,"enabled":true},
			{"id":"run-002","attempt":2,"enabled":false}
		]
	}`)
	schema := json.RawMessage(`{
		"type":"object",
		"required":["items"],
		"properties":{
			"items":{
				"type":"array",
				"items":{
					"type":"object",
					"required":["id","attempt","enabled"],
					"properties":{
						"id":{"type":"string"},
						"attempt":{"type":"integer"},
						"enabled":{"type":"boolean"}
					}
				}
			}
		}
	}`)
	require.NoError(t, ValidateJSONSchema(payload, schema))

	allocs := testing.AllocsPerRun(100, func() {
		if err := ValidateJSONSchema(payload, schema); err != nil {
			panic(err)
		}
	})
	require.Zero(t, allocs)
}

func TestValidateJSONSchemaErrorMessages(t *testing.T) {
	t.Parallel()

	itemsSchema := `{
		"type":"object",
		"properties":{
			"items":{
				"type":"array",
				"items":{
					"type":"object",
					"required":["id"],
					"properties":{"id":{"type":"string"}}
				}
			}
		}
	}`
	cases := []struct {
		name    string
		payload string
		schema  string
		want    string
	}{
		{
			name:    "nested required",
			payload: `{"items":[{"id":"ok"},{}]}`,
			schema:  itemsSchema,
			want:    "$.items[1].id is required",
		},
		{
			name:    "nested type",
			payload: `{"items":[{"id":"ok"},{"id":42}]}`,
			schema:  itemsSchema,
			want:    "$.items[1].id must be string",
		},
		{name: "root object", payload: `[]`, schema: `{"type":"object"}`, want: "$ must be object"},
		{name: "root array", payload: `{}`, schema: `{"type":"array"}`, want: "$ must be array"},
		{name: "root string", payload: `1`, schema: `{"type":"string"}`, want: "$ must be string"},
		{name: "root number", payload: `"1"`, schema: `{"type":"number"}`, want: "$ must be number"},
		{name: "root integer fraction", payload: `1.5`, schema: `{"type":"integer"}`, want: "$ must be integer"},
		{name: "root integer bool", payload: `true`, schema: `{"type":"integer"}`, want: "$ must be integer"},
		{name: "root boolean", payload: `1`, schema: `{"type":"boolean"}`, want: "$ must be boolean"},
		{name: "root null", payload: `false`, schema: `{"type":"null"}`, want: "$ must be null"},
		{
			name:    "array index path",
			payload: `[1,"x"]`,
			schema:  `{"type":"array","items":{"type":"integer"}}`,
			want:    "$[1] must be integer",
		},
		{
			name:    "object property path",
			payload: `{"a":1}`,
			schema:  `{"type":"object","properties":{"a":{"type":"string"}}}`,
			want:    "$.a must be string",
		},
		{
			name:    "required checked before property",
			payload: `{"a":1}`,
			schema:  `{"type":"object","required":["id"],"properties":{"a":{"type":"string"}}}`,
			want:    "$.id is required",
		},
		{
			name:    "missing required",
			payload: `{}`,
			schema:  `{"type":"object","required":["id"]}`,
			want:    "$.id is required",
		},
		{
			name:    "empty payload object",
			payload: ``,
			schema:  `{"type":"object"}`,
			want:    "$ must be object",
		},
		{
			name:    "empty payload string",
			payload: ``,
			schema:  `{"type":"string"}`,
			want:    "$ must be string",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateJSONSchema(json.RawMessage(tc.payload), json.RawMessage(tc.schema))
			require.EqualError(t, err, tc.want)
		})
	}
}

func TestValidateJSONSchemaInvalidInputsKeepErrorPrefixes(t *testing.T) {
	t.Parallel()

	objectSchema := json.RawMessage(`{"type":"object"}`)
	badPayloads := []string{
		`not json`,
		`{"a":}`,
		`{"a":1} trailing`,
		` `,
		`[1,]`,
		`1e999`,
		`{"a":1e999}`,
	}
	for index, payload := range badPayloads {
		t.Run("payload "+strconv.Itoa(index), func(t *testing.T) {
			t.Parallel()
			err := ValidateJSONSchema(json.RawMessage(payload), objectSchema)
			require.ErrorContains(t, err, "payload is not valid JSON:")
		})
	}

	t.Run("payload number range checked before schema error", func(t *testing.T) {
		t.Parallel()
		err := ValidateJSONSchema(json.RawMessage(`1e999`), json.RawMessage(`{"type":"string"}`))
		require.ErrorContains(t, err, "payload is not valid JSON:")
	})
	t.Run("nested payload number range checked before schema error", func(t *testing.T) {
		t.Parallel()
		err := ValidateJSONSchema(json.RawMessage(`[1e999]`), json.RawMessage(`{"type":"string"}`))
		require.ErrorContains(t, err, "payload is not valid JSON:")
	})

	badSchemas := []string{
		`not json`,
		`[]`,
		`"x"`,
		`1`,
		`true`,
		`{"type":"object"`,
	}
	for index, schema := range badSchemas {
		t.Run("schema "+strconv.Itoa(index), func(t *testing.T) {
			t.Parallel()
			err := ValidateJSONSchema(json.RawMessage(`{}`), json.RawMessage(schema))
			require.ErrorContains(t, err, "invalid payload_schema:")
		})
	}
}

func TestValidateJSONSchemaIntegerFloatSemantics(t *testing.T) {
	t.Parallel()

	integerSchema := json.RawMessage(`{"type":"integer"}`)
	for _, payload := range []string{
		`0`,
		`1`,
		`-0`,
		`-1`,
		`1.0`,
		`1e2`,
		`100e-2`,
		`1.00000000000000001`,
		`1e-999`,
		`9007199254740993`,
	} {
		t.Run("accept "+payload, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, ValidateJSONSchema(json.RawMessage(payload), integerSchema))
		})
	}
	for _, payload := range []string{`1.5`, `-0.5`, `1e20`, `true`, `"1"`, `null`} {
		t.Run("reject "+payload, func(t *testing.T) {
			t.Parallel()
			err := ValidateJSONSchema(json.RawMessage(payload), integerSchema)
			require.EqualError(t, err, "$ must be integer")
		})
	}

	numberSchema := json.RawMessage(`{"type":"number"}`)
	for _, payload := range []string{`1`, `1.5`, `-0.5`, `1e-999`} {
		require.NoError(t, ValidateJSONSchema(json.RawMessage(payload), numberSchema))
	}
	require.ErrorContains(
		t,
		ValidateJSONSchema(json.RawMessage(`1e999`), numberSchema),
		"payload is not valid JSON:",
	)
}

func TestValidateJSONSchemaDuplicateKeysUseLastValue(t *testing.T) {
	t.Parallel()

	schema := json.RawMessage(`{
		"type":"object",
		"required":["a"],
		"properties":{
			"a":{"type":"string"},
			"nested":{"type":"object","properties":{"b":{"type":"integer"}}}
		}
	}`)
	cases := []struct {
		name    string
		payload string
		wantErr string
	}{
		{name: "first invalid last valid", payload: `{"a":1,"a":"ok"}`},
		{name: "first valid last invalid", payload: `{"a":"ok","a":1}`, wantErr: "$.a must be string"},
		{name: "escaped first invalid last valid", payload: `{"a":1,"\u0061":"ok"}`},
		{name: "escaped first valid last invalid", payload: `{"a":"ok","\u0061":1}`, wantErr: "$.a must be string"},
		{name: "duplicate required present", payload: `{"a":"ok","a":"again"}`},
		{name: "nested duplicate last valid", payload: `{"a":"ok","nested":{"b":"bad","b":2}}`},
		{name: "nested duplicate last invalid", payload: `{"a":"ok","nested":{"b":2,"b":"bad"}}`, wantErr: "$.nested.b must be integer"},
		{name: "duplicate extra ignored", payload: `{"a":"ok","extra":1,"extra":"x"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateJSONSchema(json.RawMessage(tc.payload), schema)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
		})
	}

	err := ValidateJSONSchema(json.RawMessage(`{"a":"ok","extra":1e999}`), schema)
	require.ErrorContains(t, err, "payload is not valid JSON:")
}

func TestValidateJSONSchemaUnicodeAndEscapedKeys(t *testing.T) {
	t.Parallel()

	schema := json.RawMessage(`{
		"type":"object",
		"required":["日本","café","é"],
		"properties":{
			"日本":{"type":"string"},
			"café":{"type":"integer"},
			"\u00e9":{"type":"boolean"}
		}
	}`)
	require.NoError(
		t,
		ValidateJSONSchema(json.RawMessage(`{"日本":"ok","caf\u00e9":1,"é":true}`), schema),
	)
	require.EqualError(
		t,
		ValidateJSONSchema(json.RawMessage(`{"日本":1,"café":1,"é":true}`), schema),
		"$.日本 must be string",
	)
	require.EqualError(
		t,
		ValidateJSONSchema(json.RawMessage(`{"日本":"ok","café":1}`), schema),
		"$.é is required",
	)

	replacementSchema := json.RawMessage(`{"type":"object","properties":{"\ufffd":{"type":"string"}}}`)
	invalidUTF8Payload := json.RawMessage("{\"\xff\":1}")
	require.EqualError(
		t,
		ValidateJSONSchema(invalidUTF8Payload, replacementSchema),
		"$.\ufffd must be string",
	)
}

func TestValidateJSONSchemaSchemaKeyOrderAndDuplicates(t *testing.T) {
	t.Parallel()

	ordered := json.RawMessage(`{"required":["id"],"properties":{"id":{"type":"string"}},"type":"object"}`)
	require.NoError(t, ValidateJSONSchema(json.RawMessage(`{"id":"ok"}`), ordered))
	require.EqualError(t, ValidateJSONSchema(json.RawMessage(`{}`), ordered), "$.id is required")

	duplicateType := json.RawMessage(`{"type":"string","type":"integer"}`)
	require.NoError(t, ValidateJSONSchema(json.RawMessage(`1`), duplicateType))
	require.EqualError(t, ValidateJSONSchema(json.RawMessage(`"x"`), duplicateType), "$ must be integer")

	duplicateProperties := json.RawMessage(`{
		"type":"object",
		"properties":{"a":{"type":"string"},"a":{"type":"integer"}}
	}`)
	require.NoError(t, ValidateJSONSchema(json.RawMessage(`{"a":1}`), duplicateProperties))
	require.EqualError(
		t,
		ValidateJSONSchema(json.RawMessage(`{"a":"x"}`), duplicateProperties),
		"$.a must be integer",
	)
}

//nolint:gocritic // unnamed results are clear from the signature
func schemaTestNested(depth int) (json.RawMessage, json.RawMessage) {
	schema := `{"type":"string"}`
	payload := `"leaf"`
	for range depth {
		schema = fmt.Sprintf(`{"type":"object","properties":{"a":%s}}`, schema)
		payload = fmt.Sprintf(`{"a":%s}`, payload)
	}
	return json.RawMessage(schema), json.RawMessage(payload)
}

func TestValidateJSONSchemaDepthLimit(t *testing.T) {
	t.Parallel()

	schemaOK, payloadOK := schemaTestNested(JSONSchemaMaxDepth)
	require.NoError(t, ValidateJSONSchema(payloadOK, schemaOK))

	schemaOver, payloadOver := schemaTestNested(JSONSchemaMaxDepth + 1)
	err := ValidateJSONSchema(payloadOver, schemaOver)
	require.ErrorContains(t, err, "exceeds maximum schema nesting depth (32)")
	require.True(t, strings.HasPrefix(err.Error(), "$.a"))

	deepSchema, _ := schemaTestNested(JSONSchemaMaxDepth + 10)
	require.NoError(t, ValidateJSONSchema(json.RawMessage(`{}`), deepSchema))
}

func TestValidateJSONSchemaLargeAndInvalidPayloads(t *testing.T) {
	t.Parallel()

	var builder strings.Builder
	builder.WriteByte('[')
	for index := range 10000 {
		if index > 0 {
			builder.WriteByte(',')
		}
		builder.WriteString(strconv.Itoa(index))
	}
	builder.WriteByte(']')
	payload := builder.String()
	schema := json.RawMessage(`{"type":"array","items":{"type":"integer"}}`)
	require.NoError(t, ValidateJSONSchema(json.RawMessage(payload), schema))
	require.ErrorContains(
		t,
		ValidateJSONSchema(json.RawMessage(payload[:len(payload)-1]), schema),
		"payload is not valid JSON:",
	)

	deep := strings.Repeat(`[`, 10001) + strings.Repeat(`]`, 10001)
	require.ErrorContains(
		t,
		ValidateJSONSchema(json.RawMessage(deep), json.RawMessage(`{"type":"object"}`)),
		"payload is not valid JSON:",
	)
}

func TestValidateJSONSchemaCacheBoundedAndConcurrent(t *testing.T) {
	t.Parallel()

	firstSchema := json.RawMessage(`{"type":"object","properties":{"f0":{"type":"integer"}}}`)
	for index := range payloadSchemaCacheCap + 44 {
		schema := json.RawMessage(fmt.Sprintf(
			`{"type":"object","properties":{"f%d":{"type":"integer"}}}`,
			index,
		))
		payload := json.RawMessage(fmt.Sprintf(`{"f%d":%d}`, index, index))
		require.NoError(t, ValidateJSONSchema(payload, schema))
	}
	require.NoError(t, ValidateJSONSchema(json.RawMessage(`{"f0":0}`), firstSchema))

	schemas := make([]json.RawMessage, 16)
	for index := range schemas {
		schemas[index] = json.RawMessage(fmt.Sprintf(
			`{"type":"object","required":["f"],"properties":{"f":{"type":"integer"}},"x":%d}`,
			index,
		))
	}
	group := tasks.New(t)
	for worker := range 8 {
		group.Go(func() {
			for step := range 80 {
				schema := schemas[(worker+step)%len(schemas)]
				if err := ValidateJSONSchema(json.RawMessage(`{"f":1}`), schema); err != nil {
					t.Errorf("worker %d step %d: %v", worker, step, err)
				}
			}
		})
	}
	group.Wait()
}
