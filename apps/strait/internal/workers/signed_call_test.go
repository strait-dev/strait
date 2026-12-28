package workers

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// readSignedCall is what a worker does with a workflow call: it returns the call to run, or why it refuses it.
func readSignedCall(a *workerv1.TaskAssignment, secrets []string, now time.Time) (call *workerv1.TaskAssignment, answer string) {
	signed := a.GetSignedCall()
	if signed == nil {
		return nil, "unsigned"
	}
	matches, stale := false, false
	for _, secret := range secrets {
		for _, signature := range []string{signed.GetSignature(), signed.GetPreviousSignature()} {
			err := straitcrypto.VerifyRequestSignature(straitcrypto.SigningSecrets{Current: straitcrypto.NewSecretString(secret)},
				signed.GetTimestamp(), a.GetRunId(), signed.GetBody(), signature, now)
			matches = matches || err == nil
			stale = stale || errors.Is(err, straitcrypto.ErrStale)
		}
	}
	if stale {
		return nil, "stale_signature"
	}
	if !matches {
		return nil, "invalid_signature"
	}
	call = &workerv1.TaskAssignment{}
	if proto.Unmarshal(signed.GetBody(), call) != nil || call.GetRunId() != a.GetRunId() || call.GetRunKind() != workerv1.RunKind_RUN_KIND_WORKFLOW {
		return nil, "invalid_call"
	}
	return call, "run"
}

// The vectors come from an encoder and an HMAC of their own, and every SDK runs them.
func TestSignedCall_TheVectorsOfTheSpec(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join(workerSpecDir, "testdata", "signed-calls.json"))
	require.NoError(t, err)
	var file struct {
		Cases []struct {
			Name       string   `json:"name"`
			Secrets    []string `json:"secrets"`
			Now        int64    `json:"now"`
			Assignment string   `json:"assignment"`
			Answer     string   `json:"answer"`
			Body       string   `json:"body"`
		} `json:"cases"`
	}
	require.NoError(t, json.Unmarshal(raw, &file))
	require.NotEmpty(t, file.Cases)
	for _, c := range file.Cases {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			a, want := &workerv1.TaskAssignment{}, &workerv1.TaskAssignment{}
			encoded, err := base64.StdEncoding.DecodeString(c.Assignment)
			require.NoError(t, err)
			require.NoError(t, proto.Unmarshal(encoded, a))
			call, answer := readSignedCall(a, c.Secrets, time.Unix(c.Now, 0))
			require.Equal(t, c.Answer, answer)
			if answer != "run" {
				return
			}
			body, err := base64.StdEncoding.DecodeString(c.Body)
			require.NoError(t, err)
			require.NoError(t, proto.Unmarshal(body, want))
			testutil.AssertEqual(t, call, want, protocmp.Transform())
			assert.Equal(t, "send-invoice", call.GetWorkflowCall().GetWorkflow())
			assert.Equal(t, int32(32768), call.GetWorkflowCall().GetLimits().GetInlineBytes(), "a call an SDK can run")
			assert.JSONEq(t, `{"customer":"héllo ✓"}`, string(call.GetPayloadJson()))
		})
	}
}

// heldSecrets answers for the secrets of the workers and keeps the scopes it was asked for.
type heldSecrets struct {
	current, previous string
	err               error
	asked             []store.TenantScope
	// opened is called while the secrets are read.
	opened func()
}

func (h *heldSecrets) OpenWorkerSigningSecrets(_ context.Context, scope store.TenantScope) (store.WorkerSigningSecrets, error) {
	h.asked = append(h.asked, scope)
	if h.opened != nil {
		h.opened()
	}
	return store.WorkerSigningSecrets{
		Current: straitcrypto.NewSecretString(h.current), Previous: straitcrypto.NewSecretString(h.previous),
	}, h.err
}

func unsignedCall() *workerv1.TaskAssignment {
	return &workerv1.TaskAssignment{
		RunId: "run_1", AssignmentId: "a1", Attempt: 2, ClaimGeneration: 3, RunKind: workerv1.RunKind_RUN_KIND_WORKFLOW,
		PayloadJson: []byte(`{"n":1}`), RunTokenJwt: "token", TimeoutMs: 1000, IdempotencyKey: "key",
		Metadata:     map[string]string{"traceparent": "00-1-2-01", "tracestate": "x"},
		WorkflowCall: &workerv1.WorkflowCall{Workflow: "checkout", CodeVersion: "v2", Journal: []*workerv1.JournalStep{{Name: "charge"}}},
	}
}

func TestSignCall(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	const project, environment = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a01", "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a02"
	bound := callSigning{wanted: true, projectID: project, environmentID: environment}

	t.Run("a worker that does not read signed calls gets the call as before, and nothing is read", func(t *testing.T) {
		t.Parallel()
		held := &heldSecrets{current: "now"}
		got, err := signCall(t.Context(), held, unsignedCall(), callSigning{projectID: project}, now)
		require.NoError(t, err)
		testutil.AssertEqual(t, got, unsignedCall(), protocmp.Transform())
		assert.Empty(t, held.asked)
	})

	t.Run("a scope with no secret signs nothing", func(t *testing.T) {
		t.Parallel()
		got, err := signCall(t.Context(), &heldSecrets{}, unsignedCall(), bound, now)
		require.NoError(t, err)
		testutil.AssertEqual(t, got, unsignedCall(), protocmp.Transform())
	})

	t.Run("the whole call is in the body and nothing of it is beside it", func(t *testing.T) {
		t.Parallel()
		held := &heldSecrets{current: "now", previous: "before"}
		got, err := signCall(t.Context(), held, unsignedCall(), bound, now)
		require.NoError(t, err)
		for _, secret := range []string{"now", "before"} {
			call, answer := readSignedCall(got, []string{secret}, now)
			require.Equal(t, "run", answer, secret)
			testutil.AssertEqual(t, call, unsignedCall(), protocmp.Transform())
		}
		_, answer := readSignedCall(got, []string{"another"}, now)
		assert.Equal(t, "invalid_signature", answer)
		got.SignedCall = nil
		testutil.AssertEqual(t, got, &workerv1.TaskAssignment{
			RunId: "run_1", AssignmentId: "a1", Attempt: 2, ClaimGeneration: 3, RunKind: workerv1.RunKind_RUN_KIND_WORKFLOW,
		}, protocmp.Transform())
	})

	t.Run("one secret makes one signature", func(t *testing.T) {
		t.Parallel()
		got, err := signCall(t.Context(), &heldSecrets{current: "now"}, unsignedCall(), bound, now)
		require.NoError(t, err)
		assert.NotEmpty(t, got.GetSignedCall().GetSignature())
		assert.Empty(t, got.GetSignedCall().GetPreviousSignature())
	})

	t.Run("the secret is that of the key of the worker", func(t *testing.T) {
		t.Parallel()
		held := &heldSecrets{current: "now"}
		_, err := signCall(t.Context(), held, unsignedCall(), bound, now)
		require.NoError(t, err)
		_, err = signCall(t.Context(), held, unsignedCall(), callSigning{wanted: true, projectID: project}, now)
		require.NoError(t, err)
		environmentScope, err := store.NewScope(project, environment)
		require.NoError(t, err)
		projectScope, err := store.NewProjectScope(project)
		require.NoError(t, err)
		assert.Equal(t, []store.TenantScope{environmentScope, projectScope}, held.asked)
	})

	t.Run("a secret that is not there to sign with is an error and never an unsigned call", func(t *testing.T) {
		t.Parallel()
		got, err := signCall(t.Context(), &heldSecrets{err: errors.New("connection reset")}, unsignedCall(), bound, now)
		require.ErrorIs(t, err, errSecretsNotRead)
		assert.Nil(t, got)
		got, err = signCall(t.Context(), &heldSecrets{err: store.ErrWorkerSigningSecretUnreadable}, unsignedCall(), bound, now)
		require.ErrorIs(t, err, store.ErrWorkerSigningSecretUnreadable)
		require.NotErrorIs(t, err, errSecretsNotRead)
		assert.Nil(t, got)
	})

	t.Run("a call that is too large with its signature is refused", func(t *testing.T) {
		t.Parallel()
		call := unsignedCall()
		call.PayloadJson = []byte(strings.Repeat("1", maxAssignmentBytes-proto.Size(call)))
		_, err := signCall(t.Context(), &heldSecrets{current: "now"}, call, bound, now)
		require.ErrorIs(t, err, errAssignmentTooLarge)
	})
}

func workflowGatewayTask(t *testing.T, id string) store.GatewayTask {
	t.Helper()
	encoded, err := proto.Marshal(&workerv1.WorkflowCall{Workflow: "checkout", CodeVersion: "v2"})
	require.NoError(t, err)
	task := gatewayTask(id)
	task.Call.Workflow = &domain.WorkerWorkflowCall{Slug: "checkout", CodeVersion: "v2", MaxSteps: 10, Call: encoded}
	return task
}

func TestDelivery_SignsWorkflowCalls(t *testing.T) {
	t.Parallel()

	t.Run("a batch reads the secret of a worker one time, and a job is as before", func(t *testing.T) {
		t.Parallel()
		held := &heldSecrets{current: "now"}
		s := &scriptedDeliveries{heldSecrets: held, claims: [][]store.GatewayTask{{workflowGatewayTask(t, "a"), workflowGatewayTask(t, "b"), gatewayTask("c")}}}
		d, stream, _ := newScriptedDelivery(t, s, 4, 4)
		stream.ReadsSignedCalls = true
		d.pass(t.Context(), false)
		for range 2 {
			call, answer := readSignedCall((<-stream.sent).GetTaskAssignment(), []string{"now"}, time.Now())
			require.Equal(t, "run", answer)
			assert.Equal(t, "checkout", call.GetWorkflowCall().GetWorkflow())
		}
		job := (<-stream.sent).GetTaskAssignment()
		assert.Nil(t, job.GetSignedCall())
		assert.NotEmpty(t, job.GetRunTokenJwt())
		assert.Len(t, held.asked, 1)
	})

	t.Run("a worker that connects again while its secret is read does not get the call that was built before", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{claims: [][]store.GatewayTask{{workflowGatewayTask(t, "a")}}}
		d, stream, _ := newScriptedDelivery(t, s, 4, 4)
		stream.ReadsSignedCalls, stream.EnvironmentID = true, "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a02"
		s.heldSecrets = &heldSecrets{current: "now", opened: func() {
			d.registry.mu.Lock()
			defer d.registry.mu.Unlock()
			stream.EnvironmentID = ""
		}}
		d.pass(t.Context(), false)
		assert.Equal(t, []string{"a"}, s.declined)
		assert.Empty(t, stream.sent)
	})

	t.Run("a call whose secret was not read goes back to its engine", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{heldSecrets: &heldSecrets{err: errors.New("connection reset")}, claims: [][]store.GatewayTask{{workflowGatewayTask(t, "a")}}}
		d, stream, _ := newScriptedDelivery(t, s, 4, 4)
		stream.ReadsSignedCalls = true
		d.pass(t.Context(), false)
		assert.Equal(t, []string{"a"}, s.declined)
		assert.Empty(t, s.refused)
		assert.Empty(t, stream.sent)
	})

	t.Run("a call whose secret does not decrypt fails its attempt", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{heldSecrets: &heldSecrets{err: store.ErrWorkerSigningSecretUnreadable}, claims: [][]store.GatewayTask{{workflowGatewayTask(t, "a")}}}
		d, stream, _ := newScriptedDelivery(t, s, 4, 4)
		stream.ReadsSignedCalls = true
		d.pass(t.Context(), false)
		assert.Equal(t, []string{"a failed " + unbuildableAssignmentError}, s.refused)
		assert.Empty(t, s.declined)
		assert.Empty(t, stream.sent)
	})
}

// In the process of the engine a secret that was not read costs the run no attempt: nothing was sent, and the slot
// and the charge of the call are given back.
func TestWorkflowDispatch_ASecretThatWasNotReadSendsNothing(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		err     error
		notSent bool
	}{
		"the database did not answer": {err: errors.New("connection reset"), notSent: true},
		"the secret does not decrypt": {err: store.ErrWorkerSigningSecretUnreadable},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			registry := NewConnectionRegistry()
			worker := servingWorker("w1", "v2", "checkout")
			sent := make(chan *workerv1.ServerMessage, 1)
			worker.SendCh, worker.ReadsSignedCalls = sent, true
			require.NoError(t, registry.Register(worker))
			queries := newFakeWorkerDispatchQueries()
			queries.err = c.err
			d := &WorkerDispatcher{jwtSigningKey: testTokenSigningKey, registry: registry, queries: queries, resultChannels: NewResultChannelRegistry()}
			encoded, err := proto.Marshal(&workerv1.WorkflowCall{Workflow: "checkout", CodeVersion: "v2"})
			require.NoError(t, err)

			_, err = d.WorkflowDispatch(t.Context(), &workertask.WorkflowCall{
				Run:      &domain.JobRun{ID: domain.NewIDString(), ProjectID: "proj-a", QueueName: "default", Attempt: 1, ClaimGeneration: 1},
				Workflow: "checkout", CodeVersion: "v2", Timeout: time.Minute, Call: encoded,
			})
			require.ErrorIs(t, err, c.err)
			assert.Equal(t, c.notSent, errors.Is(err, ErrCallNotSent))
			assert.Empty(t, sent)
			assert.Equal(t, []store.CallVia{store.CallWorker}, queries.withdrawn)
			assert.EqualValues(t, 2, registry.Snapshot()[0].SlotsAvailable)
		})
	}
}
