package protocol

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	workerv1 "strait/internal/workers/proto/workerv1"
)

const orderSchema = `{
  "type": "object",
  "properties": {
    "order_id": {"type": "string"},
    "card": {"$ref": "#/$defs/card"},
    "items": {"type": "array", "items": {"anyOf": [
      {"type": "object", "properties": {"sku": {"type": "string"}}},
      {"type": "object", "properties": {"ssn": {"type": "string"}}}
    ]}},
    "a/b": {"type": "object", "properties": {"c~d": {}}},
    "tree": {"$ref": "#/$defs/tree"}
  },
  "$defs": {
    "card": {"type": "object", "properties": {"number": {"type": "string"}}},
    "tree": {"type": "object", "properties": {"child": {"$ref": "#/$defs/tree"}, "secret": {}}}
  }
}`

func tool(change func(*workerv1.ToolDefinition)) *workerv1.ToolCatalog {
	def := &workerv1.ToolDefinition{Name: "refund", InputSchemaJson: []byte(orderSchema)}
	change(def)
	return &workerv1.ToolCatalog{Tools: []*workerv1.ToolDefinition{{Name: "first", InputSchemaJson: []byte(`{"type":"object"}`)}, def}}
}

func TestCheckToolCatalog(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-030 a catalog of valid tools is accepted", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, CheckToolCatalog(&workerv1.ToolCatalog{}))
		require.NoError(t, CheckToolCatalog(tool(func(d *workerv1.ToolDefinition) {
			d.Name = strings.Repeat("n", 64)
			d.Description = strings.Repeat("d", MaxToolDescriptionBytes)
			d.TimeoutMs = (24 * time.Hour).Milliseconds()
			d.HiddenFields = []string{
				"/order_id", "/card", "/card/number", "/items/*/ssn", "/items/*/sku", "/a~1b/c~0d", "/tree/child/child/secret",
			}
		})))
	})

	t.Run("PROTO-030 each broken rule is refused by field and no value is repeated", func(t *testing.T) {
		t.Parallel()
		const canary = "canary-7f3a"
		schema := func(text string) func(*workerv1.ToolDefinition) {
			return func(d *workerv1.ToolDefinition) { d.InputSchemaJson = []byte(text) }
		}
		hidden := func(pointer string) func(*workerv1.ToolDefinition) {
			return func(d *workerv1.ToolDefinition) { d.HiddenFields = []string{"/order_id", pointer} }
		}
		for _, tc := range []struct {
			name, field string
			change      func(*workerv1.ToolDefinition)
		}{
			{"no name", "name", func(d *workerv1.ToolDefinition) { d.Name = "" }},
			{"long name", "name", func(d *workerv1.ToolDefinition) { d.Name = strings.Repeat("n", 65) }},
			{"name with a space", "name", func(d *workerv1.ToolDefinition) { d.Name = canary + " x" }},
			{"name with a newline", "name", func(d *workerv1.ToolDefinition) { d.Name = canary + "\n" }},
			{"name used twice", "name", func(d *workerv1.ToolDefinition) { d.Name = "first" }},
			{"long description", "description", func(d *workerv1.ToolDefinition) { d.Description = strings.Repeat("d", MaxToolDescriptionBytes+1) }},
			{"negative timeout", "timeout_ms", func(d *workerv1.ToolDefinition) { d.TimeoutMs = -1 }},
			{"long timeout", "timeout_ms", func(d *workerv1.ToolDefinition) { d.TimeoutMs = math.MaxInt64 }},
			{"no schema", "input_schema_json", schema("")},
			{"schema is not json", "input_schema_json", schema(`{"type":"object","x":"` + canary)},
			{"schema is not a schema", "input_schema_json", schema(`{"type":"` + canary + `"}`)},
			{"schema with data after it", "input_schema_json", schema(`{"type":"object"}{}`)},
			{"schema of a string", "input_schema_json", schema(`{"type":"string"}`)},
			{"schema of an object or null", "input_schema_json", schema(`{"type":["object","null"]}`)},
			{"schema with no type", "input_schema_json", schema(`{}`)},
			{"schema true", "input_schema_json", schema(`true`)},
			{"large schema", "input_schema_json", schema(`{"type":"object","title":"` + strings.Repeat("t", MaxToolSchemaBytes) + `"}`)},
			{"deep schema", "input_schema_json", schema(`{"type":"object","not":` + strings.Repeat(`{"not":`, MaxToolSchemaDepth) + `{}` + strings.Repeat(`}`, MaxToolSchemaDepth+1))},
			{"hidden field not in the schema", "hidden_fields[1]", hidden("/" + canary)},
			{"hidden field under a string", "hidden_fields[1]", hidden("/order_id/x")},
			{"hidden field by list index", "hidden_fields[1]", hidden("/items/0/ssn")},
			{"star on an object", "hidden_fields[1]", hidden("/card/*")},
			{"hidden field that hides everything", "hidden_fields[1]", hidden("")},
			{"hidden field with no slash", "hidden_fields[1]", hidden("order_id")},
			{"hidden field with a bad escape", "hidden_fields[1]", hidden("/a~2b")},
			{"long hidden field", "hidden_fields[1]", hidden("/" + strings.Repeat("tree/", MaxToolHiddenFieldBytes))},
			{"many hidden fields", "hidden_fields", func(d *workerv1.ToolDefinition) {
				for range MaxToolHiddenFields + 1 {
					d.HiddenFields = append(d.HiddenFields, "/order_id")
				}
			}},
		} {
			err := CheckToolCatalog(tool(tc.change))
			require.Error(t, err, tc.name)
			assert.Equal(t, "tool_catalog.tools[1]."+tc.field, fieldOf(t, err), tc.name)
			assert.NotContains(t, err.Error(), canary, tc.name)
		}
	})

	t.Run("PROTO-030 a schema cannot make the server read a file or call an address", func(t *testing.T) {
		t.Parallel()
		for _, ref := range []string{
			"file:///etc/passwd", "http://169.254.169.254/latest/meta-data", "https://example.com/schema.json", "other.json",
		} {
			for _, text := range []string{
				fmt.Sprintf(`{"type":"object","properties":{"a":{"$ref":%q}}}`, ref),
				fmt.Sprintf(`{"$schema":%q,"type":"object"}`, ref),
			} {
				_, err := compileToolSchema([]byte(text))
				require.ErrorContains(t, err, errSchemaReference.Error(), text)
			}
		}
	})

	t.Run("PROTO-030 the size of a catalog is bounded and fits a worker message", func(t *testing.T) {
		t.Parallel()
		many := func(count, padding int) *workerv1.ToolCatalog {
			catalog := &workerv1.ToolCatalog{}
			for i := range count {
				catalog.Tools = append(catalog.Tools, &workerv1.ToolDefinition{
					Name:            fmt.Sprintf("tool-%d", i),
					InputSchemaJson: []byte(`{"type":"object","title":"` + strings.Repeat("t", padding) + `"}`),
				})
			}
			return catalog
		}
		require.NoError(t, CheckToolCatalog(many(MaxTools, 0)))
		assert.Equal(t, "tool_catalog.tools", fieldOf(t, CheckToolCatalog(many(MaxTools+1, 0))))
		assert.Equal(t, "tool_catalog", fieldOf(t, CheckToolCatalog(many(9, 60<<10))))
		assert.Less(t, MaxToolCatalogBytes, MaxWorkerMessageBytes)
	})

	t.Run("PROTO-030 a schema that refers to itself and branches widely is checked in bounded time", func(t *testing.T) {
		t.Parallel()
		// Every level offers 20 ways back to the root, so a walk with no memory visits 20^60 schemas.
		branches := strings.TrimSuffix(strings.Repeat(`{"$ref":"#"},`, 20), ",")
		catalog := tool(func(d *workerv1.ToolDefinition) {
			d.InputSchemaJson = []byte(`{"type":"object","properties":{"a":{"anyOf":[` + branches + `]}}}`)
			d.HiddenFields = []string{strings.Repeat("/a", 60) + "/missing"}
		})
		started := time.Now()
		assert.Equal(t, "tool_catalog.tools[1].hidden_fields[0]", fieldOf(t, CheckToolCatalog(catalog)))
		assert.Less(t, time.Since(started), 5*time.Second)
	})
}

func FuzzCheckToolCatalog(f *testing.F) {
	for _, catalog := range []*workerv1.ToolCatalog{
		{},
		tool(func(d *workerv1.ToolDefinition) { d.HiddenFields = []string{"/items/*/ssn"} }),
		tool(func(d *workerv1.ToolDefinition) { d.InputSchemaJson = []byte(`{"$ref":"#"}`) }),
		tool(func(d *workerv1.ToolDefinition) { d.InputSchemaJson = []byte(`{"type":"object","$dynamicRef":"#a"}`) }),
	} {
		raw, err := proto.Marshal(catalog)
		require.NoError(f, err)
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var catalog workerv1.ToolCatalog
		if proto.Unmarshal(raw, &catalog) != nil {
			return
		}
		if err := CheckToolCatalog(&catalog); err != nil {
			assert.NotEmpty(t, fieldOf(t, err))
			return
		}
		assert.LessOrEqual(t, len(catalog.GetTools()), MaxTools)
	})
}
