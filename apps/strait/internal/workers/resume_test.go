package workers

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A retry on a worker gets what a retry over HTTP gets: the last checkpoint and the error of the attempt before.
func TestAssignment_RetryCarriesTheLastCheckpoint_WRK096(t *testing.T) {
	t.Parallel()
	now := time.Now()
	saved := now.Add(-time.Minute).UTC()
	signer := assignmentSigner{jwtSigningKey: "key"}
	call := func(payload json.RawMessage, resume *domain.CallResume) store.GatewayTask {
		run := &domain.JobRun{ID: "r", ProjectID: "p", Attempt: 2}
		what := callOf(WithResume(t.Context(), resume), run, &domain.Job{TimeoutSecs: 30}, "ik", now)
		// A gateway in another process reads the call from the row of the task.
		stored, err := json.Marshal(what)
		require.NoError(t, err)
		var read domain.WorkerCall
		require.NoError(t, json.Unmarshal(stored, &read))
		return store.GatewayTask{ID: "t", RunID: "r", ProjectID: "p", Attempt: 2, Call: read, Payload: payload}
	}

	a, err := signer.assignment(call(nil, &domain.CallResume{
		Checkpoint: json.RawMessage(`{"at":2}`), CheckpointAt: saved, PreviousError: "boom",
	}), now)
	require.NoError(t, err)
	assert.JSONEq(t, `{"at":2}`, string(a.GetLastCheckpointJson()))
	assert.True(t, saved.Equal(a.GetCheckpointAt().AsTime()))
	assert.Equal(t, "boom", a.GetPreviousError())

	a, err = signer.assignment(call(nil, &domain.CallResume{PreviousError: "boom"}), now)
	require.NoError(t, err)
	assert.Empty(t, a.GetLastCheckpointJson())
	assert.Nil(t, a.GetCheckpointAt(), "no time without a checkpoint")

	a, err = signer.assignment(call(nil, nil), now)
	require.NoError(t, err)
	assert.Empty(t, a.GetPreviousError())

	large := json.RawMessage(`"` + string(bytes.Repeat([]byte("x"), maxAssignmentBytes-2048)) + `"`)
	a, err = signer.assignment(call(large, &domain.CallResume{
		Checkpoint: json.RawMessage(`"` + string(bytes.Repeat([]byte("y"), 4096)) + `"`), CheckpointAt: saved, PreviousError: "boom",
	}), now)
	require.NoError(t, err, "a checkpoint never makes a call too large to send")
	assert.Empty(t, a.GetLastCheckpointJson())
	assert.Nil(t, a.GetCheckpointAt())
	assert.Empty(t, a.GetPreviousError())
	assert.Len(t, a.GetPayloadJson(), len(large))
}
