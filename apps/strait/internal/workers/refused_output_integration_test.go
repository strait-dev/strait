//go:build integration

package workers

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// outputOfSize is a JSON string of exactly size bytes.
func outputOfSize(size int) []byte {
	return []byte(`"` + strings.Repeat("x", size-2) + `"`)
}

// plane is a worker plane with one worker, and the dispatch that sends to it.
type plane struct {
	*routing

	gateway *liveGateway
	worker  *fakeWorker
	send    func(ctx context.Context, run *domain.JobRun, job *domain.Job) (*workertask.Result, error)
}

// planes are the two ways a run reaches a worker: its engine holds the stream, or a gateway does.
var planes = map[string]func(t *testing.T) *plane{
	"in the engine's process": func(t *testing.T) *plane {
		t.Helper()
		r := newDeliveryRouting(t)
		g := r.liveGateway("")
		return &plane{
			routing: r, gateway: g, worker: g.connect("w1", workerOptions{slots: 2, work: neverAnswers}),
			send: g.server.WorkerDispatcher(testTokenSigningKey).WorkerDispatch,
		}
	},
	"through a gateway": func(t *testing.T) *plane {
		t.Helper()
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		w := g.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		return &plane{routing: r, gateway: g, worker: w, send: r.engine(r.q, r.q).WorkerDispatch}
	},
}

// dispatch sends a new run and has answer report it. It returns what the engine got.
func (p *plane) dispatch(answer func(a *workerv1.TaskAssignment)) *workertask.Result {
	p.t.Helper()
	before := len(p.worker.assignments())
	run := p.run()
	type outcome struct {
		result *workertask.Result
		err    error
	}
	done := make(chan outcome, 1)
	p.background(func(context.Context) {
		result, err := p.send(within(p.t), run, p.job)
		done <- outcome{result, err}
	})
	answer(p.worker.waitFor(before + 1)[before])
	select {
	case got := <-done:
		require.NoError(p.t, got.err)
		require.NotNil(p.t, got.result)
		return got.result
	case <-time.After(15 * time.Second):
		require.FailNow(p.t, "the dispatch did not end")
		return nil
	}
}

func TestRefusedOutput(t *testing.T) {
	ref := &workerv1.ValueRef{Uri: "s3://bucket/values/x", SizeBytes: 1, Sha256: bytes.Repeat([]byte{1}, 32)}
	badRef := &workerv1.ValueRef{Uri: "s3://bucket/values/x", SizeBytes: 1, Sha256: []byte{1}}
	for name, start := range planes {
		t.Run("WRK-082 the output limit, "+name, func(t *testing.T) {
			p := start(t)
			require.Equal(t, 1<<20, protocol.MaxInlineOutputBytes)

			atLimit := outputOfSize(protocol.MaxInlineOutputBytes)
			got := p.dispatch(func(a *workerv1.TaskAssignment) {
				tr := result(a, atLimit)
				// The largest message a worker with an output at the limit has.
				tr.ErrorMessage = strings.Repeat("e", maxErrorMsgBytes)
				p.worker.sendResult(tr)
			})
			assert.Equal(t, workertask.StatusSuccess, got.Status)
			assert.True(t, bytes.Equal(atLimit, got.Output), "an output of %d bytes came back with %d", len(atLimit), len(got.Output))
			assert.Empty(t, p.worker.refusals())

			got = p.dispatch(func(a *workerv1.TaskAssignment) {
				p.worker.sendResult(result(a, outputOfSize(protocol.MaxInlineOutputBytes+1)))
			})
			assert.Equal(t, workertask.StatusRefused, got.Status)
			assert.Equal(t, "the output has 1048577 bytes and the largest a result carries is 1048576", got.Error)
			assert.Empty(t, got.Output)
			require.Eventually(t, func() bool { return len(p.worker.refusals()) == 1 }, 5*time.Second, 5*time.Millisecond)
			refusal := p.worker.refusals()[0]
			assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_OUTPUT_TOO_LARGE, refusal.GetCode())
			assert.Equal(t, "task_result.output_json", refusal.GetField())
			assert.Equal(t, got.AssignmentID, refusal.GetAssignmentId())

			// The stream is still the first one, and takes the next call.
			got = p.dispatch(func(a *workerv1.TaskAssignment) { p.worker.sendResult(result(a, []byte(`1`))) })
			assert.Equal(t, workertask.StatusSuccess, got.Status)
		})

		t.Run("PROTO-020 an output by reference reaches the engine, "+name, func(t *testing.T) {
			p := start(t)
			got := p.dispatch(func(a *workerv1.TaskAssignment) {
				tr := result(a, nil)
				tr.OutputRef = ref
				p.worker.sendResult(tr)
			})
			assert.Equal(t, workertask.StatusReference, got.Status)
			assert.True(t, got.Succeeded())
			stored, err := got.OutputRef()
			require.NoError(t, err)
			assert.Equal(t, new(valueRefOf(ref)), stored)
			assert.Empty(t, p.worker.refusals())
		})

		t.Run("PROTO-020 a malformed reference is refused and not lost without a word, "+name, func(t *testing.T) {
			p := start(t)
			var runID string
			got := p.dispatch(func(a *workerv1.TaskAssignment) {
				runID = a.GetRunId()
				tr := result(a, nil)
				tr.OutputRef = badRef
				p.worker.sendResult(tr)
			})
			assert.Equal(t, workertask.StatusRefused, got.Status)
			assert.Contains(t, got.Error, "the worker answered with an output_ref that cannot be used")
			require.Eventually(t, func() bool { return len(p.worker.refusals()) == 1 }, 5*time.Second, 5*time.Millisecond)
			refusal := p.worker.refusals()[0]
			assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, refusal.GetCode())
			assert.Equal(t, "task_result.output_ref", refusal.GetField())
			assert.Equal(t, runID, refusal.GetRunId())
			assert.NotContains(t, refusal.String(), badRef.GetUri(), "a refusal never holds a value of the message")

			got = p.dispatch(func(a *workerv1.TaskAssignment) {
				tr := result(a, []byte(`1`))
				tr.OutputRef = ref
				p.worker.sendResult(tr)
			})
			assert.Equal(t, workertask.StatusRefused, got.Status)
			assert.Contains(t, got.Error, "both output_json and output_ref")
		})

		t.Run("PROTO-020 a worker cannot name the status of a reference itself, "+name, func(t *testing.T) {
			p := start(t)
			got := p.dispatch(func(a *workerv1.TaskAssignment) {
				tr := result(a, []byte(`{"key":"values/other/value"}`))
				tr.Status = string(workertask.StatusReference)
				p.worker.sendResult(tr)
			})
			assert.False(t, got.Succeeded(), got.Status)
		})

		t.Run("RUNS-006 a payload by reference is sent as one, "+name, func(t *testing.T) {
			p := start(t)
			run, got := p.run(), make(chan *workertask.Result, 1)
			run.Payload, run.PayloadRef = nil, new(valueRefOf(ref))
			p.background(func(context.Context) {
				result, err := p.send(within(t), run, p.job)
				assert.NoError(t, err)
				got <- result
			})
			a := p.worker.waitFor(1)[0]
			assert.Empty(t, a.GetPayloadJson())
			assert.Equal(t, valueRefOf(ref), valueRefOf(a.GetPayloadRef()))
			p.worker.sendResult(result(a, []byte(`1`)))
			assert.Equal(t, workertask.StatusSuccess, (<-got).Status)
		})

		t.Run("WRK-082 the output of a failed call is dropped and its own error stays, "+name, func(t *testing.T) {
			p := start(t)
			got := p.dispatch(func(a *workerv1.TaskAssignment) {
				tr := result(a, outputOfSize(protocol.MaxInlineOutputBytes+1))
				tr.Status, tr.ErrorMessage = wordFailed, "boom"
				p.worker.sendResult(tr)
			})
			assert.Equal(t, workertask.StatusFailed, got.Status)
			assert.Equal(t, "boom", got.Error)
			assert.Empty(t, got.Output)
			assert.Empty(t, p.worker.refusals())
		})

		t.Run("WRK-225 the largest payload a trigger takes reaches a worker, and one too large for a message ends for good, "+name, func(t *testing.T) {
			p := start(t)
			// 5 MiB on the way in. The database writes a space after each comma.
			const trigger = 5 << 20
			largest := "[" + strings.TrimSuffix(strings.Repeat("1,", (trigger-2)/2), ",") + "]"
			// A short text that the database writes in full, 1001 digits for each number.
			tooLarge := "[" + strings.TrimSuffix(strings.Repeat("1e1000,", 9000), ",") + "]"

			run, got := p.run(), make(chan *workertask.Result, 1)
			p.withPayload(run, largest)
			p.background(func(context.Context) {
				result, err := p.send(within(t), run, p.job)
				assert.NoError(t, err)
				got <- result
			})
			a := p.worker.waitFor(1)[0]
			assert.Greater(t, len(a.GetPayloadJson()), 7<<20)
			p.worker.sendResult(result(a, []byte(`1`)))
			assert.Equal(t, workertask.StatusSuccess, (<-got).Status)

			run = p.run()
			p.withPayload(run, tooLarge)
			refused, err := p.send(within(t), run, p.job)
			require.NoError(t, err)
			assert.Equal(t, workertask.StatusRefused, refused.Status)
			assert.Contains(t, refused.Error, "too large to be sent to a worker")

			next := p.dispatch(func(a *workerv1.TaskAssignment) { p.worker.sendResult(result(a, []byte(`1`))) })
			assert.Equal(t, workertask.StatusSuccess, next.Status, "the worker's stream is still open")
		})
	}

	t.Run("WRK-082 an output a worker reports when it connects again is refused the same way", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		first := g.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		engine := r.engine(r.q, r.q)
		results := make(chan *workertask.Result, 2)
		for range 2 {
			run := r.run()
			r.background(func(context.Context) {
				result, err := engine.WorkerDispatch(within(t), run, r.job)
				assert.NoError(t, err)
				results <- result
			})
		}
		sent := first.waitFor(2)

		reported := func(a *workerv1.TaskAssignment) *workerv1.InFlightTask {
			return &workerv1.InFlightTask{
				RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(), Status: "completed",
			}
		}
		tooLarge, byRef := reported(sent[0]), reported(sent[1])
		tooLarge.OutputJson, byRef.OutputRef = outputOfSize(protocol.MaxInlineOutputBytes+1), badRef
		second := g.connect("w1", workerOptions{slots: 2, work: neverAnswers, inFlight: []*workerv1.InFlightTask{tooLarge, byRef}})

		for range 2 {
			assert.Equal(t, workertask.StatusRefused, (<-results).Status)
		}
		require.Eventually(t, func() bool { return len(second.refusals()) == 2 }, 5*time.Second, 5*time.Millisecond)
		assert.Equal(t, "registration.in_flight_tasks.output_json", second.refusals()[0].GetField())
		assert.Equal(t, "registration.in_flight_tasks.output_ref", second.refusals()[1].GetField())
	})
}

// withPayload gives the run a payload as the database writes it.
func (r *routing) withPayload(run *domain.JobRun, payload string) {
	r.t.Helper()
	require.NoError(r.t, r.env.DB.Pool.QueryRow(context.Background(),
		`UPDATE runs SET payload = $2::jsonb WHERE id = $1 RETURNING payload`, run.ID, payload).Scan(&run.Payload))
}

func TestWorkerClosesItsStream(t *testing.T) {
	t.Run("SDK-079 the stream ends without an error once the result sent before the close is stored", func(t *testing.T) {
		r := newDeliveryRouting(t)
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 1, work: neverAnswers})
		task := r.addressed(1, "w1", "g1", "e")[0]
		r.notify(GatewayChannel("g1"))
		a := w.waitFor(1)[0]

		w.sendResult(result(a, []byte(`{"last":true}`)))
		require.NoError(t, w.stream.CloseSend())

		assert.Equal(t, io.EOF, <-w.ended, "a normal end has no error")
		stored, err := r.q.GetWorkerTask(context.Background(), task.ID)
		require.NoError(t, err)
		require.NotNil(t, stored.Result, "the result was stored before the stream ended")
		assert.JSONEq(t, `{"last":true}`, string(stored.Result.Output))
	})

	t.Run("SDK-079 a worker that closed learns that its last result was not stored", func(t *testing.T) {
		r := newDeliveryRouting(t)
		r.resultRetryWindow = 300 * time.Millisecond
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 1, work: neverAnswers})
		r.addressed(1, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		a := w.waitFor(1)[0]
		refuseResultWrites(t, context.Background(), r.env, 1_000)

		w.sendResult(result(a, []byte(`{}`)))
		require.NoError(t, w.stream.CloseSend())

		select {
		case err := <-w.ended:
			assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, refusalOf(t, err).GetCode())
		case <-time.After(taskResultWriteTimeout):
			assert.Fail(t, "the stream did not end")
		}
	})
}

func TestReconnectAtTheStreamLimit(t *testing.T) {
	t.Run("WRK-040 a reconnecting worker is refused until its old stream has ended", func(t *testing.T) {
		r := newDeliveryRouting(t)
		limit := newCappedConnectionLimit(map[string]int{r.projectID: 1})
		g := r.liveGateway("g1", WithConnectionLimit(limit))
		old := g.connect("w1", workerOptions{slots: 1, work: neverAnswers})

		refused, err := g.client.StreamTasks(g.authenticated(t))
		require.NoError(t, err)
		_, err = refused.Recv()
		refusal := refusalOf(t, err)
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, refusal.GetCode())
		assert.Positive(t, refusal.GetRetryAfterMs(), "the worker is told to try again")
		assert.Equal(t, "active", r.workerRow("w1").Status, "the stream in use stays")
		assert.Empty(t, old.ended)

		old.leave()
		require.Eventually(t, func() bool { return limit.liveCount(r.projectID) == 0 }, 5*time.Second, 5*time.Millisecond)
		g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		assert.Equal(t, 1, limit.liveCount(r.projectID))
	})
}
