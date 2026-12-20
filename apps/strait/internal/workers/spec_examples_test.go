package workers

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

const workerSpecDir = "../../protocol/worker/v1"

// specExample is one stream of the written spec, message by message.
type specExample struct {
	Title    string      `json:"title"`
	Exchange []specEntry `json:"exchange"`
}

type specEntry struct {
	From string `json:"from"`
	Note string `json:"note"`
	// Refused is the field for which the gateway refuses the message.
	Refused string          `json:"refused"`
	Message json.RawMessage `json:"message"`
	End     *struct {
		Status string          `json:"status"`
		Error  json.RawMessage `json:"error"`
	} `json:"end"`
}

func specExamples(t *testing.T) map[string]specExample {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(workerSpecDir, "examples", "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	out := map[string]specExample{}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		require.NoError(t, err)
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		var example specExample
		require.NoError(t, decoder.Decode(&example), file)
		require.NotEmpty(t, example.Title, file)
		out[filepath.Base(file)] = example
	}
	return out
}

// parseSpecMessage reads a message as the spec writes it: the JSON form of protobuf, with the value itself in a
// field that ends in _json. A field the .proto file does not have fails.
func parseSpecMessage(t *testing.T, raw json.RawMessage, into proto.Message) {
	t.Helper()
	var value any
	require.NoError(t, json.Unmarshal(raw, &value))
	packed, err := json.Marshal(mapFields(value, func(key string, field any) (string, any) {
		if !strings.HasSuffix(key, "_json") {
			return key, field
		}
		text, err := json.Marshal(field)
		require.NoError(t, err)
		return key, text
	}))
	require.NoError(t, err)
	require.NoError(t, protojson.Unmarshal(packed, into), string(raw))
}

// mapFields returns a copy of a JSON value with change applied to every field of its objects. It does not go into
// a field that ends in _json: that one is a value of customer code.
func mapFields(value any, change func(key string, field any) (string, any)) any {
	switch value := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(value))
		for key, field := range value {
			if !strings.HasSuffix(key, "_json") {
				field = mapFields(field, change)
			}
			key, field = change(key, field)
			out[key] = field
		}
		return out
	case []any:
		out := make([]any, len(value))
		for i, item := range value {
			out[i] = mapFields(item, change)
		}
		return out
	default:
		return value
	}
}

// visitMessages calls visit for the message and for every message inside it.
func visitMessages(m protoreflect.Message, visit func(protoreflect.Message)) {
	visit(m)
	m.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsMap():
			if field.MapValue().Message() != nil {
				value.Map().Range(func(_ protoreflect.MapKey, item protoreflect.Value) bool {
					visitMessages(item.Message(), visit)
					return true
				})
			}
		case field.Message() == nil:
		case field.IsList():
			for i := range value.List().Len() {
				visitMessages(value.List().Get(i).Message(), visit)
			}
		default:
			visitMessages(value.Message(), visit)
		}
		return true
	})
}

func caseName(msg proto.Message) string {
	m := msg.ProtoReflect()
	field := m.WhichOneof(m.Descriptor().Oneofs().ByName("payload"))
	if field == nil {
		return protocol.MessageUnknown
	}
	return string(field.Name())
}

// PROTO-044: every example of the written spec parses with the generated code, the gateway takes or refuses it as the
// spec says, and every message of the protocol has an example.
func TestSpecExamples_PROTO044_EachParsesAndEveryMessageHasOne(t *testing.T) {
	t.Parallel()
	seen := map[protoreflect.FullName]bool{}
	for name, example := range specExamples(t) {
		play := &specPlay{at: name, state: protocol.StateConnecting, calls: map[string]string{}, seen: seen}
		for i, entry := range example.Exchange {
			require.NotEqual(t, protocol.StateClosed, play.state, "%s: entry %d comes after the end of the stream", name, i)
			play.take(t, entry)
		}
		assert.Equal(t, protocol.StateClosed, play.state, "%s shows how the stream ends", name)
	}
	messages := workerv1.File_worker_v1_worker_proto.Messages()
	for i := range messages.Len() {
		assert.True(t, seen[messages.Get(i).FullName()], "%s has no example in %s", messages.Get(i).Name(), workerSpecDir)
	}
}

// specPlay holds the messages of one example against the rules of the gateway.
type specPlay struct {
	at    string
	state protocol.StreamState
	// calls has the run of every call the worker was sent or has reported.
	calls map[string]string
	seen  map[protoreflect.FullName]bool
}

func (p *specPlay) take(t *testing.T, entry specEntry) {
	t.Helper()
	switch {
	case entry.End != nil:
		p.end(t, entry)
	case entry.From == "worker":
		msg := &workerv1.WorkerMessage{}
		parseSpecMessage(t, entry.Message, msg)
		p.shared(t, msg)
		p.worker(t, msg, entry.Refused)
	case entry.From == "strait":
		msg := &workerv1.ServerMessage{}
		parseSpecMessage(t, entry.Message, msg)
		p.shared(t, msg)
		p.server(t, msg)
	default:
		require.Failf(t, "nobody sent it", "%s: %q", p.at, entry.From)
	}
}

// shared checks what holds in both directions.
func (p *specPlay) shared(t *testing.T, msg proto.Message) {
	t.Helper()
	visitMessages(msg.ProtoReflect(), func(m protoreflect.Message) {
		p.seen[m.Descriptor().FullName()] = true
		if field := m.Descriptor().Fields().ByName("run_id"); field != nil && m.Has(field) {
			id := m.Get(field).String()
			assert.NotEqual(t, id, internalRunID(id), "%s: %s is not the public id of a run", p.at, id)
		}
	})
}

func (p *specPlay) worker(t *testing.T, msg *workerv1.WorkerMessage, refused string) {
	t.Helper()
	kind := caseName(msg)
	action := protocol.OnWorkerMessage(p.state, kind)
	if action == protocol.ActionClose {
		_, err := workerRegistrationFromFirstMessage(msg)
		require.Error(t, err)
		assert.Equal(t, refused, refusedField(err), "%s: %s while the stream is %s", p.at, kind, p.state)
		return
	}
	require.Contains(t, []protocol.Action{protocol.ActionHandle, protocol.ActionIgnore}, action, "%s: %s while the stream is %s", p.at, kind, p.state)
	err := validateWorkerMessage(msg, time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC))
	if reg := msg.GetRegistration(); reg != nil {
		if _, err = checkProtocolVersion(protocol.Current().Protocol, reg.GetProtocolVersion()); err == nil {
			err = validateRegistration(reg)
		}
		for _, call := range reg.GetInFlightTasks() {
			p.calls[call.GetAssignmentId()] = call.GetRunId()
		}
	}
	if refused != "" {
		require.Error(t, err, "%s: the gateway takes the %s", p.at, kind)
		assert.Equal(t, refused, refusedField(err), p.at)
		return
	}
	require.NoError(t, err, p.at)
	require.NoError(t, protocol.CheckCredits(msg.GetCredits()), p.at)
	require.NoError(t, protocol.CheckToolCatalog(msg.GetToolCatalog()), p.at)
	p.aboutACall(t, msg)
}

// aboutACall checks that a message about a call names one the worker has.
func (p *specPlay) aboutACall(t *testing.T, msg *workerv1.WorkerMessage) {
	t.Helper()
	var assignment, run string
	switch {
	case msg.GetAck() != nil:
		assignment, run = msg.GetAck().GetAssignmentId(), msg.GetAck().GetId()
	case msg.GetTaskResult() != nil:
		assignment, run = msg.GetTaskResult().GetAssignmentId(), msg.GetTaskResult().GetRunId()
	case msg.GetStepSave() != nil:
		assignment, run = msg.GetStepSave().GetAssignmentId(), msg.GetStepSave().GetRunId()
	default:
		return
	}
	assert.Equal(t, run, p.calls[assignment], "%s: the worker has no such call", p.at)
}

func (p *specPlay) server(t *testing.T, msg *workerv1.ServerMessage) {
	t.Helper()
	next, allowed := protocol.OnServerMessage(p.state, caseName(msg))
	require.True(t, allowed, "%s: %s while the stream is %s", p.at, caseName(msg), p.state)
	p.state = next
	if call := msg.GetTaskAssignment(); call != nil {
		assert.NotContains(t, p.calls, call.GetAssignmentId(), "%s: every call has an id of its own", p.at)
		p.calls[call.GetAssignmentId()] = call.GetRunId()
		require.NoError(t, protocol.CheckSavedResults(call.GetSavedResults()), p.at)
	}
	if detail := msg.GetError(); detail != nil {
		_, err := protocol.Status(detail)
		assert.NoError(t, err, p.at)
	}
}

func (p *specPlay) end(t *testing.T, entry specEntry) {
	t.Helper()
	p.state = protocol.StateClosed
	var want codes.Code
	require.NoError(t, want.UnmarshalJSON([]byte(`"`+entry.End.Status+`"`)), p.at)
	if entry.End.Error == nil {
		assert.Equal(t, codes.OK, want, "%s: an end that is not OK says why", p.at)
		return
	}
	detail := &workerv1.ErrorDetail{}
	parseSpecMessage(t, entry.End.Error, detail)
	got, err := protocol.Status(detail)
	require.NoError(t, err, p.at)
	assert.Equal(t, want, got.Code(), "%s: the gRPC status of %s", p.at, detail.GetCode())
}

// refusedField returns the field a refusal of the gateway names.
func refusedField(err error) string {
	if malformed, ok := errors.AsType[*malformedWorkerMessageError](err); ok {
		return malformed.field
	}
	for _, detail := range status.Convert(err).Details() {
		if detail, ok := detail.(*workerv1.ErrorDetail); ok {
			return detail.GetField()
		}
	}
	return ""
}

// PROTO-044: what the examples say about the steps of a workflow run fits the schemas of the workflow protocol, which
// carries the same fields over HTTP.
func TestSpecExamples_PROTO044_StepsFitTheWorkflowProtocol(t *testing.T) {
	t.Parallel()
	schemas := workflowProtocolSchemas(t)
	saves, rows := 0, 0
	for name, example := range specExamples(t) {
		for _, entry := range example.Exchange {
			if entry.Message == nil {
				continue
			}
			var msg map[string]map[string]any
			require.NoError(t, json.Unmarshal(entry.Message, &msg), name)
			if save := msg["step_save"]; save != nil {
				saves++
				body := map[string]any{"steps": save["steps"]}
				if met, ok := save["met"]; ok {
					body["met"] = met
				}
				fitsSchema(t, schemas, "save-request.json", body, name)
			}
			call, _ := msg["task_assignment"]["workflow_call"].(map[string]any)
			cleanup, _ := call["cleanup"].(map[string]any)
			for _, part := range []map[string]any{call, cleanup} {
				journal, _ := part["journal"].([]any)
				for _, row := range journal {
					rows++
					fitsSchema(t, schemas, "definitions.json#/$defs/journalStep", row, name)
				}
			}
		}
	}
	assert.Positive(t, saves)
	assert.Positive(t, rows)
}

const (
	workflowSchemaDir = "../../protocol/workflow/v1/schemas"
	workflowSchemaURL = "https://strait.dev/protocol/workflow/v1/"
)

func workflowProtocolSchemas(t *testing.T) *jsonschema.Compiler {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(workflowSchemaDir, "*.json"))
	require.NoError(t, err)
	compiler := jsonschema.NewCompiler()
	for _, file := range files {
		raw, err := os.ReadFile(file)
		require.NoError(t, err)
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		require.NoError(t, err)
		require.NoError(t, compiler.AddResource(workflowSchemaURL+filepath.Base(file), doc))
	}
	return compiler
}

// fitsSchema validates a value of the stream with the names the workflow protocol gives its fields.
func fitsSchema(t *testing.T, schemas *jsonschema.Compiler, ref string, value any, at string) {
	t.Helper()
	schema, err := schemas.Compile(workflowSchemaURL + ref)
	require.NoError(t, err)
	raw, err := json.Marshal(mapFields(value, func(key string, field any) (string, any) {
		return strings.TrimSuffix(key, "_json"), field
	}))
	require.NoError(t, err)
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	require.NoError(t, err)
	assert.NoError(t, schema.Validate(doc), "%s: %s", at, raw)
}
