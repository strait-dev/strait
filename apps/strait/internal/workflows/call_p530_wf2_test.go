package workflows

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// WFL-103: a call that is still under way when the run deadline comes is canceled at the deadline, not at the
// default timeout of a call, and the call ends as a failure of the call.
func TestEngineRunCall_WFL103_TheRunDeadlineCancelsTheCallUnderWay(t *testing.T) {
	t.Parallel()
	const runID = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	deadline := time.Now().Add(400 * time.Millisecond)
	db := &fakeCallStore{
		run: store.WorkflowCallRun{
			RunID: runID, ProjectID: "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61", Workflow: "checkout", CodeVersion: "v1",
			State: domain.RunStateRunning, Attempt: 1, MaxAttempts: 3, Claim: 4, IdempotencyKey: "ik", Mode: domain.ExecutionModeHTTP,
			EndpointID: "ep", DeadlineAt: &deadline,
		},
		secrets: store.WorkflowSigningSecrets{URL: "https://example.com/api/strait", Current: straitcrypto.NewSecret([]byte("whsec_x"))},
	}
	canceled := make(chan struct{})
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done() // the customer code is still running its step
		close(canceled)
		return nil, r.Context().Err()
	})}
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "key", Client: client})
	require.NoError(t, err)

	started := time.Now()
	_, err = engine.RunCall(t.Context(), runID, 4)
	require.NoError(t, err)
	select {
	case <-canceled:
	default:
		t.Fatal("the request of the call was not canceled")
	}
	assert.Less(t, time.Since(started), 5*time.Second, "the call ended at the deadline, not at the default timeout")
	assert.GreaterOrEqual(t, time.Since(started), 300*time.Millisecond)
	assert.Len(t, db.ended, 1, "the call is ended once")
}
