package workflows

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/store"
)

// lifecycleStore is a CallStore and a ControlStore in memory, for the tests of pause, cancel, deadlines and cleanups.
type lifecycleStore struct {
	journals map[string][]store.JournalRow
	parents  map[string]store.WorkflowCleanupParent

	control     store.WorkflowRunControl
	controlErr  error
	reason      string
	announce    store.WorkflowQueuedAnnouncer
	controlRuns []string
}

var (
	_ CallStore    = (*lifecycleStore)(nil)
	_ ControlStore = (*lifecycleStore)(nil)
	_ cleanupStore = (*lifecycleStore)(nil)
)

func (s *lifecycleStore) GetWorkflowCallRun(context.Context, string) (*store.WorkflowCallRun, error) {
	return nil, store.ErrRunNotFound
}

func (s *lifecycleStore) ReadWorkflowJournal(_ context.Context, _ store.ProjectScope, runID string, _ uuid.UUID, _ int) (store.JournalPage, error) {
	rows := s.journals[runID]
	return store.JournalPage{Rows: rows, Total: len(rows)}, nil
}

func (s *lifecycleStore) OpenWorkflowEndpoint(context.Context, store.TenantScope, string) (store.WorkflowSigningSecrets, error) {
	return store.WorkflowSigningSecrets{URL: "https://shop.example.com/api/strait", Current: crypto.NewSecretString("whsec_test")}, nil
}

func (s *lifecycleStore) EndWorkflowCall(_ context.Context, _ store.ProjectScope, _ store.WorkflowCallEnd, decide func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error) {
	return decide(store.WorkflowCallState{State: "running", Held: true, Attempt: 1, MaxAttempts: 3}), nil
}

func (s *lifecycleStore) GetWorkflowCleanupParent(_ context.Context, _ store.TenantScope, runID string) (store.WorkflowCleanupParent, error) {
	parent, ok := s.parents[runID]
	if !ok {
		return store.WorkflowCleanupParent{}, store.ErrRunNotFound
	}
	return parent, nil
}

func (s *lifecycleStore) PauseWorkflowRun(_ context.Context, _ store.TenantScope, runID string) (store.WorkflowRunControl, error) {
	s.controlRuns = append(s.controlRuns, runID)
	return s.control, s.controlErr
}

func (s *lifecycleStore) ResumeWorkflowRun(_ context.Context, _ store.TenantScope, runID string, announce store.WorkflowQueuedAnnouncer) (store.WorkflowRunControl, error) {
	s.controlRuns = append(s.controlRuns, runID)
	s.announce = announce
	return s.control, s.controlErr
}

func (s *lifecycleStore) CancelWorkflowRun(_ context.Context, _ store.TenantScope, runID, reason string, _ time.Time) (store.WorkflowRunControl, error) {
	s.controlRuns = append(s.controlRuns, runID)
	s.reason = reason
	return s.control, s.controlErr
}

func newLifecycleEngine(t *testing.T, db CallStore) *Engine {
	t.Helper()
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "run-token-key", Client: &http.Client{Transport: http.DefaultTransport}})
	require.NoError(t, err)
	return engine
}

func lifecycleScope(t *testing.T, projectID string) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	return scope
}

// lifecycleDecider decides the end of a call of a run with the default retry policy.
func lifecycleDecider(t *testing.T, end CallEnd) decider {
	t.Helper()
	policy, err := parseRetryPolicy(nil)
	require.NoError(t, err)
	return decider{end: end, policy: policy, now: time.Now(), random: 0.5}
}
