package workers

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// openStates returns the states in which a stream carries messages.
func openStates() []protocol.StreamState {
	return []protocol.StreamState{protocol.StateConnecting, protocol.StateRegistered, protocol.StateDraining}
}

// oneofCases returns the names of the messages one side may send, in the order of the .proto file.
func oneofCases(msg proto.Message) []string {
	fields := msg.ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
	out := make([]string, 0, fields.Len())
	for i := range fields.Len() {
		out = append(out, string(fields.Get(i).Name()))
	}
	return out
}

// PROTO-045: the table the gateway reads has a row for each message of the .proto file and no other.
func TestStateTable_PROTO045_HasEveryMessageOnce(t *testing.T) {
	t.Parallel()
	workerRules, serverRules := protocol.WorkerMessageRules(), protocol.ServerMessageRules()
	worker, server := make([]string, 0, len(workerRules)), make([]string, 0, len(serverRules))
	for _, rule := range workerRules {
		worker = append(worker, rule.Message)
		for _, state := range openStates() {
			assert.Contains(t, []protocol.Action{protocol.ActionHandle, protocol.ActionIgnore, protocol.ActionRefuse, protocol.ActionClose},
				protocol.OnWorkerMessage(state, rule.Message), "%s while %s", rule.Message, state)
		}
		assert.Equal(t, protocol.ActionUnread, protocol.OnWorkerMessage(protocol.StateClosed, rule.Message))
	}
	assert.Equal(t, append(oneofCases(&workerv1.WorkerMessage{}), protocol.MessageUnknown), worker)
	for _, rule := range serverRules {
		server = append(server, rule.Message)
		assert.NotEmpty(t, rule.In, rule.Message)
		_, allowed := protocol.OnServerMessage(protocol.StateClosed, rule.Message)
		assert.False(t, allowed, "%s after the end", rule.Message)
	}
	assert.Equal(t, oneofCases(&workerv1.ServerMessage{}), server)
	_, allowed := protocol.OnServerMessage(protocol.StateRegistered, "other")
	assert.False(t, allowed, "a message that is not in the table")
}

// PROTO-045: the written spec shows the table the gateway reads.
func TestStateTable_PROTO045_TheSpecShowsTheTableOfTheGateway(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join(workerSpecDir, "README.md"))
	require.NoError(t, err)
	for name, want := range map[string]string{"worker messages": workerTable(), "server messages": serverTable()} {
		// The blank line after it makes a row that only the spec has fail too.
		assert.Contains(t, string(raw), "\n\n"+want+"\n", "the table of %s in protocol/worker/v1/README.md must be:\n\n%s", name, want)
	}
	for _, state := range protocol.StreamStates() {
		assert.Contains(t, string(raw), "\n| `"+string(state)+"` | ", "the spec says what %s means", state)
	}
}

func workerTable() string {
	var b strings.Builder
	b.WriteString("| Message | connecting | registered | draining |\n|---|---|---|---|\n")
	for _, rule := range protocol.WorkerMessageRules() {
		name := "`" + rule.Message + "`"
		if rule.Message == protocol.MessageUnknown {
			name = "any other"
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", name, rule.Connecting, rule.Registered, rule.Draining)
	}
	return b.String()
}

func serverTable() string {
	var b strings.Builder
	b.WriteString("| Message | connecting | registered | draining | The stream is then |\n|---|---|---|---|---|\n")
	for _, rule := range protocol.ServerMessageRules() {
		fmt.Fprintf(&b, "| `%s` |", rule.Message)
		for _, state := range openStates() {
			if slices.Contains(rule.In, state) {
				b.WriteString(" yes |")
			} else {
				b.WriteString(" no |")
			}
		}
		if rule.Enters == "" {
			b.WriteString(" as before |\n")
		} else {
			fmt.Fprintf(&b, " %s |\n", rule.Enters)
		}
	}
	return b.String()
}

// PROTO-045: the receive loop and the hand-off of a stream act on the state in the table: a drain changes the state, no
// assignment follows it, and the messages of the worker are still taken.
func TestStateTable_PROTO045_TheGatewayActsOnTheStateOfTheStream(t *testing.T) {
	t.Parallel()
	worker := &ConnectedWorker{WorkerID: "w1", handoff: newStreamHandoff()}
	for _, tt := range []struct {
		state protocol.StreamState
		enter func()
	}{
		{state: protocol.StateRegistered, enter: func() {}},
		{state: protocol.StateDraining, enter: worker.handoff.drain},
	} {
		tt.enter()
		guard := newWorkerStreamGuard(nil)
		guard.worker = worker
		require.Equal(t, tt.state, guard.state())
		sent := worker.handoff.claim(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_TaskAssignment{
			TaskAssignment: &workerv1.TaskAssignment{AssignmentId: string(tt.state)},
		}})
		assert.Equal(t, protocol.MayAssign(tt.state), sent, tt.state)
		for _, rule := range protocol.WorkerMessageRules() {
			if rule.Message == "token_refresh" {
				// The guard hands it to the goroutine that owns the token, not to the receive loop.
				require.Equal(t, protocol.ActionHandle, rule.In(tt.state))
				continue
			}
			handled, err := guard.admit(t.Context(), "w1", messageOfKind(t, rule.Message))
			require.NoError(t, err, rule.Message)
			assert.Equal(t, rule.In(tt.state) == protocol.ActionHandle, handled, "%s while %s", rule.Message, tt.state)
		}
	}
}

// messageOfKind returns a message the gateway takes when the state allows its kind.
func messageOfKind(t *testing.T, kind string) *workerv1.WorkerMessage {
	t.Helper()
	switch kind {
	case "task_result":
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: 1}}}
	case "log_line":
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_LogLine{LogLine: &workerv1.LogLine{RunId: "r"}}}
	case "ack":
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Ack{Ack: &workerv1.Acknowledged{Id: "r"}}}
	}
	msg := &workerv1.WorkerMessage{}
	if field := msg.ProtoReflect().Descriptor().Fields().ByName(protoreflect.Name(kind)); field != nil {
		msg.ProtoReflect().Set(field, msg.ProtoReflect().NewField(field))
	}
	return msg
}
