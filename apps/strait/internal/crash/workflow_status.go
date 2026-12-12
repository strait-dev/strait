//go:build crash

package crash

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"time"

	"strait/internal/domain"
)

// AtWorkflowStatusWrite holds the transaction that moves a workflow run to the
// status at its commit. The write is one statement of a longer transaction, so
// a process killed at the statement would take the whole transaction with it:
// held at the commit, the change commits although the process is already dead,
// and nothing it would have done after the commit can have happened.
func AtWorkflowStatusWrite(status domain.WorkflowRunStatus) RelayPoint {
	return RelayPoint{
		table: "workflow_runs", timing: triggerAfterUpdate, level: triggerRowLevel,
		when:     fmt.Sprintf("WHEN (NEW.status = '%s' AND OLD.status IS DISTINCT FROM NEW.status)", status),
		atCommit: true,
	}
}

// WorkflowListener is a webhook receiver subscribed to the stack project's
// completed workflows, and a client of its live workflow run updates.
type WorkflowListener struct {
	s    *Stack
	Feed *RelayFeed

	mu     sync.Mutex
	bodies []string
}

// ListenToWorkflows subscribes both. Call it after the project exists.
func (s *Stack) ListenToWorkflows(ctx context.Context) (*WorkflowListener, error) {
	l := &WorkflowListener{s: s}
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		l.mu.Lock()
		l.bodies = append(l.bodies, string(body))
		l.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	s.addCloser(receiver.Close)
	if err := s.relayExec(ctx, `
		INSERT INTO webhook_subscriptions (project_id, webhook_url, event_types, secret)
		VALUES ($1, $2, ARRAY['workflow.completed'], 'whsec_crash')`, s.projectID, receiver.URL); err != nil {
		return nil, fmt.Errorf("add a webhook subscription: %w", err)
	}
	feed, err := s.watchLive(ctx, domain.RealtimeChannel(s.projectID, domain.RealtimeWorkflowRuns))
	if err != nil {
		return nil, err
	}
	l.Feed = feed
	return l, nil
}

// Received returns the delivered bodies that name the pipeline run.
func (l *WorkflowListener) Received(pipelineRunID string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(l.bodies), func(body string) bool {
		return !strings.Contains(body, pipelineRunID)
	})
}

// WaitReceived waits until a delivery about the pipeline run arrived.
func (l *WorkflowListener) WaitReceived(ctx context.Context, pipelineRunID string, within time.Duration) error {
	_, _, err := relayWait(ctx, within, "the webhook of "+pipelineRunID,
		func(context.Context) (int, error) { return len(l.Received(pipelineRunID)), nil },
		func(n int) bool { return n > 0 })
	return err
}

// StateEvent returns the id of the event that says the pipeline run entered the
// state.
func (l *WorkflowListener) StateEvent(ctx context.Context, pipelineRunID, state string) (string, error) {
	return relayRead(ctx, func(ctx context.Context) (string, error) {
		var id string
		err := l.s.DB.QueryRow(ctx, `
			SELECT id::text FROM event_outbox
			WHERE aggregate_type = 'workflow_run' AND aggregate_id = $1 AND payload->>'state' = $2`,
			pipelineRunID, state).Scan(&id)
		return id, err
	})
}
