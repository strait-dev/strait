//go:build integration

package conformance

import (
	"cmp"
	"context"
	"encoding/json"
	"io/fs"
	"net/http"
	"slices"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	binary := buildServer(t, "")
	scripts, err := Scripts(Sessions(), protocol.Current().Protocol)
	require.NoError(t, err)

	var server Server
	for deployment, modes := range deployments {
		deployed := startServer(t, binary, modes...)
		server = deployed
		for _, script := range scripts {
			id := "PROTO-046 PROTO-047"
			if script.Name == "canceled" {
				id = "PROTO-056"
			}
			t.Run(id+" the reference client keeps to "+script.Version.String()+" "+script.Name+" with "+deployment, func(t *testing.T) {
				t.Parallel()
				runner := Runner{Server: deployed, HTTP: http.DefaultClient}
				result, err := runner.Run(t.Context(), script, ReferenceWorker)
				require.NoError(t, err)
				assert.Equal(t, protocol.Current().Protocol.Newest().String(), result.Values["server_version"])
			})
		}
	}

	t.Run("PROTO-056 the suite fails a client that does not stop the handler of a canceled call", func(t *testing.T) {
		t.Parallel()
		script := scripts[slices.IndexFunc(scripts, func(s *Script) bool { return s.Name == "canceled" })]
		runner := Runner{Server: server, HTTP: http.DefaultClient}
		_, err := runner.Run(t.Context(), script, func(ctx context.Context, session Session) error {
			handle := session.Handle
			session.Handle = func(_ context.Context, attempt int, payload json.RawMessage) (Answer, error) {
				return handle(ctx, attempt, payload)
			}
			return ReferenceWorker(ctx, session)
		})
		var diverged *DivergenceError
		require.ErrorAs(t, err, &diverged)
		assert.Equal(t, "worker task_result", diverged.Want)
		assert.Equal(t, "worker task_result where task_result.output_json is missing", diverged.Got)
	})

	named := func(name string) *Script {
		return scripts[slices.IndexFunc(scripts, func(s *Script) bool { return s.Name == name })]
	}
	completed, reconnected := named("completed"), named("reconnected")
	for name, broken := range map[string]struct {
		script *Script
		edit   func(*workerv1.WorkerMessage) *workerv1.WorkerMessage
		want   DivergenceError
	}{
		"does not report the call it runs": {
			script: reconnected,
			edit: func(m *workerv1.WorkerMessage) *workerv1.WorkerMessage {
				if r := m.GetRegistration(); r != nil {
					r.InFlightTasks = nil
				}
				return m
			},
			want: DivergenceError{Step: 7, Want: "worker registration", Got: "worker registration where registration.in_flight_tasks is missing"},
		},
		"skips the ack": {
			edit: without(func(m *workerv1.WorkerMessage) bool { return m.GetAck() != nil }),
			want: DivergenceError{Step: 5, Want: "worker ack", Got: "worker task_result"},
		},
		"never beats": {
			edit: without(func(m *workerv1.WorkerMessage) bool { return m.GetHeartbeat() != nil }),
			want: DivergenceError{Step: 6, Want: "worker heartbeat", Got: "worker task_result"},
		},
		"sends a field the protocol does not have": {
			edit: func(m *workerv1.WorkerMessage) *workerv1.WorkerMessage {
				if r := m.GetTaskResult(); r != nil {
					r.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
				}
				return m
			},
			want: DivergenceError{Step: 7, Want: "worker task_result", Got: "worker task_result where field 99 of task_result is not in the protocol"},
		},
		"sends a field the session does not have": {
			edit: func(m *workerv1.WorkerMessage) *workerv1.WorkerMessage {
				if r := m.GetTaskResult(); r != nil {
					r.ErrorMessage = "none"
				}
				return m
			},
			want: DivergenceError{Step: 7, Want: "worker task_result", Got: "worker task_result where task_result.error_message is not in the session"},
		},
		"answers for another attempt": {
			edit: func(m *workerv1.WorkerMessage) *workerv1.WorkerMessage {
				if r := m.GetTaskResult(); r != nil {
					r.Attempt = 2
				}
				return m
			},
			want: DivergenceError{Step: 7, Want: "worker task_result", Got: "worker task_result where task_result.attempt: want 1, got 2"},
		},
		"states a version the server refuses": {
			edit: func(m *workerv1.WorkerMessage) *workerv1.WorkerMessage {
				if r := m.GetRegistration(); r != nil {
					r.ProtocolVersion = "0.1"
				}
				return m
			},
			want: DivergenceError{Step: 1, Want: "worker registration", Got: "worker registration where registration.protocol_version: want the protocol_version of this session, " + completed.Version.String() + ", got 0.1"},
		},
	} {
		t.Run("PROTO-048 the suite fails a client that "+name, func(t *testing.T) {
			t.Parallel()
			runner := Runner{Server: server, HTTP: http.DefaultClient, HandlerTimeout: 2 * time.Second}
			_, err := runner.Run(t.Context(), cmp.Or(broken.script, completed), brokenWorker(broken.edit))
			var diverged *DivergenceError
			require.ErrorAs(t, err, &diverged)
			assert.Equal(t, broken.want, DivergenceError{Step: diverged.Step, Want: diverged.Want, Got: diverged.Got})
			assert.GreaterOrEqual(t, len(diverged.Before), diverged.Step-1, "the report names the messages that came before")
		})
	}
}

// A server that speaks 1.1 accepts 1.0 too, and the suite runs the sessions of both.
func TestConformanceOfTwoReleases(t *testing.T) {
	t.Parallel()
	const released = `{"protocol": ["1.0", "1.1"], "sdks": []}`
	list, err := protocol.ParseReleaseList([]byte(released))
	require.NoError(t, err)
	session, err := fs.ReadFile(Sessions(), "1.0/completed.json")
	require.NoError(t, err)
	scripts, err := Scripts(fstest.MapFS{
		"1.0/completed.json":   {Data: session},
		"1.1/completed.json":   {Data: session},
		"1.1/only-in-1.1.json": {Data: session},
	}, list.Protocol)
	require.NoError(t, err)
	require.Len(t, scripts, 3)

	server := startServer(t, buildServer(t, released), "all")
	for _, script := range scripts {
		t.Run("PROTO-047 a server of 1.1 serves "+script.Version.String()+" "+script.Name, func(t *testing.T) {
			t.Parallel()
			runner := Runner{Server: server, HTTP: http.DefaultClient}
			result, err := runner.Run(t.Context(), script, ReferenceWorker)
			require.NoError(t, err)
			assert.Equal(t, "1.1", result.Values["server_version"])
			if script.Version == list.Protocol.Newest() {
				assert.NotContains(t, result.Values, "upgrade_notice")
			} else {
				assert.NotEmpty(t, result.Values["upgrade_notice"], "a worker of the previous release is told to upgrade")
			}
		})
	}
}
