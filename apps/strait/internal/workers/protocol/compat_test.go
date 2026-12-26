package protocol

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	workerv1 "strait/internal/workers/proto/workerv1"
)

const (
	moduleDir   = "../../.."
	fixturesDir = "../../../testdata/protocol"
)

func TestProtocolFixtures(t *testing.T) {
	t.Parallel()

	for i, version := range Current().Protocol.Supported() {
		t.Run("PROTO-012 the messages of version "+version.String()+" still parse", func(t *testing.T) {
			t.Parallel()
			for dir, fresh := range map[string]func() proto.Message{
				"worker": func() proto.Message { return &workerv1.WorkerMessage{} },
				"server": func() proto.Message { return &workerv1.ServerMessage{} },
			} {
				covered := map[protoreflect.Name]bool{}
				sources, err := filepath.Glob(filepath.Join(fixturesDir, version.String(), dir, "*.json"))
				require.NoError(t, err)
				binaries, err := filepath.Glob(filepath.Join(fixturesDir, version.String(), dir, "*.binpb"))
				require.NoError(t, err)
				require.NotEmpty(t, sources)
				require.Len(t, binaries, len(sources), "run make proto-release")

				for _, source := range sources {
					text, err := os.ReadFile(source)
					require.NoError(t, err)
					binary, err := os.ReadFile(strings.TrimSuffix(source, ".json") + ".binpb")
					require.NoError(t, err)

					fromText, fromBinary := fresh(), fresh()
					require.NoError(t, protojson.Unmarshal(text, fromText), source)
					require.NoError(t, proto.Unmarshal(binary, fromBinary), source)
					// A field that changed its number or type lands in the unknown fields or in
					// another field, and then the two forms differ.
					assert.True(t, proto.Equal(fromText, fromBinary), "%s: the JSON and the binary form differ", source)

					msg := fromBinary.ProtoReflect()
					payload := msg.WhichOneof(msg.Descriptor().Oneofs().ByName("payload"))
					require.NotNil(t, payload, source)
					covered[payload.Name()] = true
				}
				if i == 0 {
					cases := fresh().ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
					for j := range cases.Len() {
						assert.True(t, covered[cases.Get(j).Name()], "%s has no fixture", cases.Get(j).FullName())
					}
				}
			}
		})
	}
}

func TestAddedField(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-010 an old reader ignores an added field and a new reader sees its default", func(t *testing.T) {
		t.Parallel()
		// The next .proto file: today's with one more field in the assignment.
		next := protodesc.ToFileDescriptorProto(workerv1.File_worker_v1_worker_proto)
		for _, message := range next.GetMessageType() {
			if message.GetName() == "TaskAssignment" {
				message.Field = append(message.Field, &descriptorpb.FieldDescriptorProto{
					Name: new("added"), JsonName: new("added"), Number: new(int32(1000)),
					Type:  descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
					Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				})
			}
		}
		file, err := protodesc.NewFile(next, protoregistry.GlobalFiles)
		require.NoError(t, err)
		assignment := file.Messages().ByName("TaskAssignment")
		added := assignment.Fields().ByName("added")

		today := &workerv1.TaskAssignment{RunId: "run", Attempt: 2, SavedResults: []*workerv1.SavedResult{{StepName: "s"}}}
		raw, err := proto.Marshal(today)
		require.NoError(t, err)

		newReader := dynamicpb.NewMessage(assignment)
		require.NoError(t, proto.Unmarshal(raw, newReader))
		assert.False(t, newReader.Has(added))
		assert.Empty(t, newReader.Get(added).String())

		newReader.Set(added, protoreflect.ValueOfString("new"))
		raw, err = proto.Marshal(newReader)
		require.NoError(t, err)
		var oldReader workerv1.TaskAssignment
		require.NoError(t, proto.Unmarshal(raw, &oldReader))
		require.NotEmpty(t, oldReader.ProtoReflect().GetUnknown())
		oldReader.ProtoReflect().SetUnknown(nil)
		assert.True(t, proto.Equal(today, &oldReader))
	})
}

// The baseline is the protocol as last released. CI runs this test in the static job, where buf is
// installed.
func TestProtocolBreakingChanges(t *testing.T) {
	t.Parallel()

	bufPath, err := exec.LookPath("buf")
	if err != nil {
		t.Skip("buf is not installed; the static job runs this test")
	}
	config, err := os.ReadFile(filepath.Join(moduleDir, "buf.yaml"))
	require.NoError(t, err)
	current, err := os.ReadFile(filepath.Join(moduleDir, "proto", "worker", "v1", "worker.proto"))
	require.NoError(t, err)
	baseline, err := filepath.Abs(filepath.Join(fixturesDir, "baseline.binpb"))
	require.NoError(t, err)

	const credits, reason = "  int32 total = 1;\n", "  FAILURE_REASON_NON_RETRYABLE = 2;\n"
	for _, tc := range []struct {
		name, from, to string
		// What buf says about it. Empty when the change is allowed.
		finding string
	}{
		{name: "PROTO-010 the committed protocol keeps the released one"},
		{name: "PROTO-010 adding an optional field passes", from: credits, to: credits + "  optional string note = 2;\n"},
		{name: "PROTO-010 adding an enum value passes", from: reason, to: reason + "  FAILURE_REASON_ADDED = 3;\n"},
		{name: "PROTO-011 removing a field", from: credits, finding: "was deleted"},
		{name: "PROTO-011 removing a field and reserving its tag", from: credits, to: "  reserved 1;\n  reserved \"total\";\n", finding: "was deleted"},
		{name: "PROTO-011 changing a type", from: credits, to: "  string total = 1;\n", finding: "changed type"},
		{name: "PROTO-011 reusing a tag", from: credits, to: "  int32 extra = 1;\n  int32 total = 2;\n", finding: "changed name"},
		{name: "PROTO-011 removing an enum value", from: reason, finding: "was deleted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			source := string(current)
			if tc.from != "" {
				require.Equal(t, 1, strings.Count(source, tc.from))
				source = strings.Replace(source, tc.from, tc.to, 1)
			}
			dir := t.TempDir()
			protoDir := filepath.Join(dir, "proto", "worker", "v1")
			require.NoError(t, os.MkdirAll(protoDir, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "buf.yaml"), config, 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(protoDir, "worker.proto"), []byte(source), 0o600))

			cmd := exec.CommandContext(t.Context(), bufPath, "breaking", "--against", baseline)
			cmd.Dir = dir
			out, err := cmd.CombinedOutput()
			if tc.finding == "" {
				require.NoError(t, err, "%s", out)
				return
			}
			// Exit code 100 is a finding. Any other failure, such as a file that does not
			// compile, proves nothing.
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", out)
			assert.Equal(t, 100, exit.ExitCode(), "%s", out)
			assert.Contains(t, string(out), tc.finding)
		})
	}
}
