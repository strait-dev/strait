package protocol

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"google.golang.org/protobuf/proto"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// toolNamePattern is what every model provider accepts as a tool name.
var toolNamePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// toolSchemaURL is the base of a tool schema. It never resolves to anything.
const toolSchemaURL = "strait-tool:///input.json"

// listItem is the hidden field token that stands for every item of a list.
const listItem = "*"

var (
	errSchemaReference = errors.New("a tool schema may refer only to itself")
	errSchemaTooDeep   = errors.New("tool schema nests too deep")
)

// noSchemaLoader refuses every reference that leaves a schema. The library's own loader opens files,
// and a worker must not be able to make the server read one or call an address.
type noSchemaLoader struct{}

func (noSchemaLoader) Load(string) (any, error) { return nil, errSchemaReference }

// CheckToolCatalog refuses a catalog Strait cannot use: a name that repeats or that a model provider
// would refuse, an input schema that is not a JSON Schema of an object, a hidden field the schema
// does not have, or a size over the limits. The error is a *FieldError.
func CheckToolCatalog(catalog *workerv1.ToolCatalog) error {
	if len(catalog.GetTools()) > MaxTools {
		return &FieldError{Field: "tool_catalog.tools", Reason: fmt.Sprintf("has more than %d tools", MaxTools)}
	}
	if proto.Size(catalog) > MaxToolCatalogBytes {
		return &FieldError{Field: "tool_catalog", Reason: fmt.Sprintf("is over %d bytes", MaxToolCatalogBytes)}
	}
	names := make(map[string]struct{}, len(catalog.GetTools()))
	for i, tool := range catalog.GetTools() {
		refuse := func(field, reason string) error {
			return &FieldError{Field: "tool_catalog.tools[" + strconv.Itoa(i) + "]." + field, Reason: reason}
		}
		if !toolNamePattern.MatchString(tool.GetName()) {
			return refuse("name", "must be 1 to 64 letters, digits, underscores or hyphens")
		}
		if _, repeated := names[tool.GetName()]; repeated {
			return refuse("name", "is used by an earlier tool")
		}
		names[tool.GetName()] = struct{}{}
		if err := checkTool(tool, refuse); err != nil {
			return err
		}
	}
	return nil
}

func checkTool(tool *workerv1.ToolDefinition, refuse func(field, reason string) error) error {
	if len(tool.GetDescription()) > MaxToolDescriptionBytes {
		return refuse("description", fmt.Sprintf("is over %d bytes", MaxToolDescriptionBytes))
	}
	if tool.GetTimeoutMs() < 0 || tool.GetTimeoutMs() > MaxToolTimeout.Milliseconds() {
		return refuse("timeout_ms", "is out of range")
	}
	if len(tool.GetInputSchemaJson()) > MaxToolSchemaBytes {
		return refuse("input_schema_json", fmt.Sprintf("is over %d bytes", MaxToolSchemaBytes))
	}
	schema, err := compileToolSchema(tool.GetInputSchemaJson())
	if err != nil {
		return refuse("input_schema_json", "is not a JSON Schema that stands on its own")
	}
	if !describesObject(schema) {
		return refuse("input_schema_json", `must have "type": "object"`)
	}
	if len(tool.GetHiddenFields()) > MaxToolHiddenFields {
		return refuse("hidden_fields", fmt.Sprintf("has more than %d entries", MaxToolHiddenFields))
	}
	for i, pointer := range tool.GetHiddenFields() {
		field := "hidden_fields[" + strconv.Itoa(i) + "]"
		tokens, ok := splitPointer(pointer)
		if !ok {
			return refuse(field, "is not a JSON Pointer")
		}
		if !hasField(schema, tokens) {
			return refuse(field, "is not in the input schema")
		}
	}
	return nil
}

func compileToolSchema(raw []byte) (*jsonschema.Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("decode schema: %w", err)
	}
	if nestsDeeperThan(doc, MaxToolSchemaDepth) {
		return nil, errSchemaTooDeep
	}
	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(noSchemaLoader{})
	if err := compiler.AddResource(toolSchemaURL, doc); err != nil {
		return nil, fmt.Errorf("add schema: %w", err)
	}
	schema, err := compiler.Compile(toolSchemaURL)
	if err != nil {
		return nil, fmt.Errorf("compile schema: %w", err)
	}
	return schema, nil
}

// nestsDeeperThan stops one level past the limit, so the input does not decide how deep it recurses.
func nestsDeeperThan(value any, levels int) bool {
	deeper := func(child any) bool { return nestsDeeperThan(child, levels-1) }
	switch value := value.(type) {
	case map[string]any:
		return levels == 0 || slices.ContainsFunc(slices.Collect(maps.Values(value)), deeper)
	case []any:
		return levels == 0 || slices.ContainsFunc(value, deeper)
	default:
		return false
	}
}

func describesObject(schema *jsonschema.Schema) bool {
	if schema.Types == nil {
		return false
	}
	types := schema.Types.ToStrings()
	return len(types) == 1 && types[0] == "object"
}

// splitPointer reads a JSON Pointer (RFC 6901) to a field, so the empty pointer, which is the whole
// input, is not one.
func splitPointer(pointer string) ([]string, bool) {
	if len(pointer) > MaxToolHiddenFieldBytes || !strings.HasPrefix(pointer, "/") {
		return nil, false
	}
	tokens := strings.Split(pointer[1:], "/")
	for i, token := range tokens {
		rest := strings.NewReplacer("~0", "", "~1", "").Replace(token)
		if strings.Contains(rest, "~") {
			return nil, false
		}
		// ~1 first, so that ~01 becomes ~1 and not a slash.
		tokens[i] = strings.ReplaceAll(strings.ReplaceAll(token, "~1", "/"), "~0", "~")
	}
	return tokens, true
}

// schemaStep is a schema reached with part of a pointer still to follow.
type schemaStep struct {
	schema *jsonschema.Schema
	left   int
}

// hasField reports whether the input described by schema can hold the field the tokens lead to. It
// visits each schema once for each token, so a schema that refers to itself ends and one with many
// branches stays cheap.
func hasField(schema *jsonschema.Schema, tokens []string) bool {
	seen := make(map[schemaStep]struct{})
	queue := []schemaStep{{schema: schema, left: len(tokens)}}
	for len(queue) > 0 {
		step := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		if step.schema == nil {
			continue
		}
		if step.left == 0 {
			return true
		}
		if _, visited := seen[step]; visited {
			continue
		}
		seen[step] = struct{}{}
		for _, same := range sameValue(step.schema) {
			queue = append(queue, schemaStep{schema: same, left: step.left})
		}
		for _, child := range childSchemas(step.schema, tokens[len(tokens)-step.left]) {
			queue = append(queue, schemaStep{schema: child, left: step.left - 1})
		}
	}
	return false
}

// childSchemas returns the schemas of the value one token below schema.
func childSchemas(schema *jsonschema.Schema, token string) []*jsonschema.Schema {
	var children []*jsonschema.Schema
	if token == listItem {
		children = itemSchemas(schema)
	}
	if property, ok := schema.Properties[token]; ok {
		children = append(children, property)
	}
	return children
}

// sameValue returns the schemas that describe the same value as schema does.
func sameValue(schema *jsonschema.Schema) []*jsonschema.Schema {
	same := []*jsonschema.Schema{schema.Ref, schema.Then, schema.Else}
	if schema.DynamicRef != nil {
		same = append(same, schema.DynamicRef.Ref)
	}
	same = append(same, schema.AllOf...)
	same = append(same, schema.AnyOf...)
	return append(same, schema.OneOf...)
}

func itemSchemas(schema *jsonschema.Schema) []*jsonschema.Schema {
	items := append([]*jsonschema.Schema{schema.Items2020}, schema.PrefixItems...)
	switch older := schema.Items.(type) {
	case *jsonschema.Schema:
		items = append(items, older)
	case []*jsonschema.Schema:
		items = append(items, older...)
	}
	return items
}
