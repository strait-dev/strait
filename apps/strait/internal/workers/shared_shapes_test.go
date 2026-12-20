package workers

import (
	"bytes"
	"cmp"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// sharedShapes is protocol/shapes.json.
type sharedShapes struct {
	Description string                 `json:"description"`
	Shapes      map[string]sharedShape `json:"shapes"`
	Values      map[string][]string    `json:"values"`
}

type sharedShape struct {
	Note   string   `json:"note"`
	Fields []string `json:"fields"`
	Worker struct {
		Messages []string          `json:"messages"`
		Names    map[string]string `json:"names"`
	} `json:"worker"`
	Workflow struct {
		Schema string            `json:"schema"`
		Names  map[string]string `json:"names"`
	} `json:"workflow"`
}

func readSharedShapes(t *testing.T) sharedShapes {
	t.Helper()
	raw, err := os.ReadFile("../../protocol/shapes.json")
	require.NoError(t, err)
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var out sharedShapes
	require.NoError(t, decoder.Decode(&out))
	require.NotEmpty(t, out.Shapes)
	return out
}

// PROTO-044: the shapes that REST and the two protocols share have the same fields in the messages of the worker
// protocol, in the schemas of the workflow protocol and in the types the server stores.
func TestSharedShapes_PROTO044_TheProtocolsHaveTheFieldsOfRest(t *testing.T) {
	t.Parallel()
	shapes := readSharedShapes(t)
	messages := workerv1.File_worker_v1_worker_proto.Messages()
	for name, shape := range shapes.Shapes {
		for _, message := range shape.Worker.Messages {
			descriptor := messages.ByName(protoreflect.Name(message))
			require.NotNil(t, descriptor, "%s: no message %s", name, message)
			for _, field := range shape.Fields {
				spelled := cmp.Or(shape.Worker.Names[field], field)
				assert.NotNil(t, descriptor.Fields().ByName(protoreflect.Name(spelled)), "%s: %s has no %s", name, message, spelled)
			}
		}
		properties := schemaProperties(t, shape.Workflow.Schema)
		for _, field := range shape.Fields {
			assert.Contains(t, properties, cmp.Or(shape.Workflow.Names[field], field), "%s: %s", name, shape.Workflow.Schema)
		}
	}
	for name, stored := range map[string]any{"typed_error": domain.DeclaredError{}, "value_ref": domain.ValueRef{}} {
		assert.ElementsMatch(t, shapes.Shapes[name].Fields, jsonFields(stored), name)
	}
}

// PROTO-044: a word that REST and the protocols share has one list of values.
func TestSharedShapes_PROTO044_TheProtocolsHaveTheValuesOfRest(t *testing.T) {
	t.Parallel()
	values := readSharedShapes(t).Values
	assert.ElementsMatch(t, words(domain.StepStates()), values["step.status"])
	assert.ElementsMatch(t, words(domain.WorkerStatuses()), values["worker.status"])
	assert.ElementsMatch(t, words(domain.FinalRunStates()), values["child_run.status"])
	for ref, value := range map[string]string{
		"definitions.json#/$defs/journalStep/properties/state":           "step.status",
		"definitions.json#/$defs/childRun/properties/state":              "child_run.status",
		"definitions.json#/$defs/wait/properties/invoke/properties/kind": "kind",
	} {
		var schema struct {
			Enum []string `json:"enum"`
		}
		require.NoError(t, json.Unmarshal(schemaPart(t, ref), &schema))
		assert.ElementsMatch(t, values[value], schema.Enum, ref)
	}
}

func words[S ~string](values []S) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, string(value))
	}
	return out
}

func jsonFields(of any) []string {
	var out []string
	for field := range reflect.TypeOf(of).Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		out = append(out, name)
	}
	return out
}

func schemaProperties(t *testing.T, ref string) map[string]json.RawMessage {
	t.Helper()
	var schema struct {
		Properties map[string]json.RawMessage `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(schemaPart(t, ref), &schema), ref)
	require.NotEmpty(t, schema.Properties, ref)
	return schema.Properties
}

// schemaPart returns the part of a workflow schema that file.json#/a/b names.
func schemaPart(t *testing.T, ref string) json.RawMessage {
	t.Helper()
	file, path, _ := strings.Cut(ref, "#/")
	raw, err := os.ReadFile(filepath.Join(workflowSchemaDir, file))
	require.NoError(t, err)
	part := json.RawMessage(raw)
	for key := range strings.SplitSeq(path, "/") {
		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(part, &fields), ref)
		require.Contains(t, fields, key, ref)
		part = fields[key]
	}
	return part
}
