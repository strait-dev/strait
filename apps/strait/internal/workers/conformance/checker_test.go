package conformance

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

func completedScript(t *testing.T) *Script {
	t.Helper()
	releases, err := protocol.NewReleases(protocol.Version{Major: 1})
	require.NoError(t, err)
	scripts, err := Scripts(Sessions(), releases)
	require.NoError(t, err)
	for _, s := range scripts {
		if s.Name == "completed" {
			return s
		}
	}
	require.FailNow(t, "the suite has no session named completed")
	return nil
}

func TestChecker(t *testing.T) {
	t.Parallel()
	names := Session{WorkerID: "w", Queue: "q", JobSlug: "j", ProtocolVersion: "1.0"}
	registration := NewClient(names).registration()
	task := &workerv1.TaskAssignment{
		RunId: "run", JobSlug: "j", Queue: "q", PayloadJson: []byte(`{"answers":[{"output":{"ok":true}}]}`),
		RunTokenJwt: "token", AssignmentId: "task", Attempt: 1, IdempotencyKey: "key", ClaimGeneration: 7,
	}
	result := func(claim int64) *workerv1.WorkerMessage {
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
			RunId: "run", AssignmentId: "task", Attempt: 1, Status: statusSuccess, OutputJson: []byte(`{ "ok" : true }`), ClaimGeneration: claim,
		}}}
	}
	// connect takes a fresh checker to its first assignment.
	connect := func(t *testing.T) *checker {
		t.Helper()
		c := newChecker(completedScript(t).Steps, bindings{
			"worker_id": names.WorkerID, "queue": names.Queue, "job_slug": names.JobSlug, "protocol_version": names.ProtocolVersion,
		})
		c.message(SideWorker, registration)
		c.message(SideServer, &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Ack{Ack: &workerv1.Acknowledged{Id: "w"}}})
		c.message(SideWorker, heartbeat()) // Before connected, and not at its step.
		connected := &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Connected{Connected: &workerv1.Connected{
			ProtocolVersion: "1.0",
			ConnectionToken: &workerv1.ConnectionToken{Token: "t", ExpiresAt: heartbeat().GetHeartbeat().GetSentAt(), RefreshAfterMs: 1},
		}}}
		// A field of a newer server, which a worker ignores and the suite with it.
		connected.GetConnected().ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 88, protowire.VarintType), 1))
		c.message(SideServer, connected)
		c.message(SideServer, &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: task}})
		require.NoError(t, c.wait(t.Context(), 4, time.Second))
		return c
	}

	t.Run("PROTO-046 a session in order passes, with its heartbeats anywhere", func(t *testing.T) {
		t.Parallel()
		c := connect(t)
		c.message(SideWorker, heartbeat())
		c.message(SideWorker, acknowledge(task))
		c.message(SideWorker, heartbeat())
		c.message(SideWorker, heartbeat())
		c.message(SideWorker, result(7))
		c.closed()
		require.NoError(t, c.wait(t.Context(), 8, time.Second))
		assert.Equal(t, "run", c.bound()["run_id"])
	})

	for name, tt := range map[string]struct {
		send func(*checker)
		want string
	}{
		"a result without the claim of its assignment": {
			send: func(c *checker) {
				c.message(SideWorker, acknowledge(task))
				c.message(SideWorker, heartbeat())
				c.message(SideWorker, result(0))
			},
			want: "step 7: want worker task_result, got worker task_result where task_result.claim_generation is missing",
		},
		"a result sent twice": {
			send: func(c *checker) {
				c.message(SideWorker, acknowledge(task))
				c.message(SideWorker, heartbeat())
				c.message(SideWorker, result(7))
				c.message(SideWorker, result(7))
			},
			want: "step 8: want worker close, got worker task_result",
		},
		"a message after the close": {
			send: func(c *checker) {
				c.message(SideWorker, acknowledge(task))
				c.message(SideWorker, heartbeat())
				c.message(SideWorker, result(7))
				c.closed()
				c.message(SideServer, &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: task}})
			},
			want: "step 9: want nothing more, got server task_assignment",
		},
		"a message this build does not know": {
			send: func(c *checker) {
				msg := &workerv1.WorkerMessage{}
				msg.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 77, protowire.BytesType), nil))
				c.message(SideWorker, msg)
			},
			want: "step 5: want worker ack, got worker message of an unknown kind",
		},
		"a dropped stream": {
			send: func(c *checker) { c.ended("worker", t.Context().Err()) },
			want: "step 5: want worker ack, got the end of the stream from the worker: OK",
		},
		"only the first of two divergences": {
			send: func(c *checker) {
				c.closed()
				c.message(SideWorker, result(7))
			},
			want: "step 5: want worker ack, got worker close",
		},
	} {
		t.Run("PROTO-048 the report names "+name, func(t *testing.T) {
			t.Parallel()
			c := connect(t)
			tt.send(c)
			err := c.wait(t.Context(), 100, time.Second)
			var diverged *DivergenceError
			require.ErrorAs(t, err, &diverged)
			assert.Contains(t, err.Error(), tt.want+" (before it: worker registration, server ack, worker heartbeat, server connected")
		})
	}

	t.Run("PROTO-048 a message that never comes is a divergence", func(t *testing.T) {
		t.Parallel()
		c := connect(t)
		err := c.wait(t.Context(), 5, 10*time.Millisecond)
		assert.ErrorContains(t, err, "step 5: want worker ack, got nothing within 10ms")
	})
}
