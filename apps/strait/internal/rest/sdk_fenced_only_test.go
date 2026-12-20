package rest

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// fencedCall is the scope and attempt a fenced SDK call received.
type fencedCall struct {
	method  string
	project string
	attempt int
}

// fencedOnlyStore answers only the fenced forms of the SDK's calls and records what they held. Its
// unfenced forms fail the test: an SDK handler has no call to fall back to.
type fencedOnlyStore struct {
	*APIStoreMock

	t     *testing.T
	calls []fencedCall
}

func (f *fencedOnlyStore) UpsertRunStateForActiveRun(_ context.Context, scope store.ProjectScope, _ *domain.RunState, attempt int) error {
	f.record("UpsertRunStateForActiveRun", scope, attempt)
	return nil
}

func (f *fencedOnlyStore) ListRunStateForActiveRun(_ context.Context, scope store.ProjectScope, _ string, attempt int) ([]domain.RunState, error) {
	f.record("ListRunStateForActiveRun", scope, attempt)
	return nil, nil
}

func (f *fencedOnlyStore) UpdateHeartbeatForActiveRun(_ context.Context, scope store.ProjectScope, _ string, attempt int) error {
	f.record("UpdateHeartbeatForActiveRun", scope, attempt)
	return nil
}

func (f *fencedOnlyStore) UpsertRunState(context.Context, *domain.RunState) error {
	f.t.Error("the SDK wrote run state through the unfenced call")
	return nil
}

func (f *fencedOnlyStore) ListRunState(context.Context, string) ([]domain.RunState, error) {
	f.t.Error("the SDK read run state through the unfenced call")
	return nil, nil
}

func (f *fencedOnlyStore) UpdateHeartbeat(context.Context, string) error {
	f.t.Error("the SDK wrote a heartbeat through the unfenced call")
	return nil
}

func (f *fencedOnlyStore) record(method string, scope store.ProjectScope, attempt int) {
	f.calls = append(f.calls, fencedCall{method: method, project: scope.ProjectID(), attempt: attempt})
}

// TestDB008_SDKCallsAreFencedByTheTokensProjectAndAttempt covers DB-008 on the SDK plane: a handler
// reaches the store only through the call that holds the project and the attempt of the token's run.
func TestDB008_SDKCallsAreFencedByTheTokensProjectAndAttempt(t *testing.T) {
	t.Parallel()

	fenced := &fencedOnlyStore{APIStoreMock: &APIStoreMock{}, t: t}
	srv := newTestServer(t, fenced, &mockQueue{}, &mockPublisher{})
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-7")
	ctx = context.WithValue(ctx, ctxRunAttemptKey, 3)

	_, err := srv.handleSDKSetState(ctx, &SDKSetStateInput{
		RunID: "run-1", Body: SDKSetStateRequest{Key: "cursor", Value: json.RawMessage(`"a"`)},
	})
	require.NoError(t, err)
	_, err = srv.handleSDKListState(ctx, &SDKRunIDInput{RunID: "run-1"})
	require.NoError(t, err)
	_, err = srv.handleSDKHeartbeat(ctx, &SDKRunIDInput{RunID: "run-1"})
	require.NoError(t, err)

	assert.Equal(t, []fencedCall{
		{method: "UpsertRunStateForActiveRun", project: "proj-7", attempt: 3},
		{method: "ListRunStateForActiveRun", project: "proj-7", attempt: 3},
		{method: "UpdateHeartbeatForActiveRun", project: "proj-7", attempt: 3},
	}, fenced.calls)
}
