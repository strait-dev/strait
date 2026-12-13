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

	"strait/internal/clickhouse"
	"strait/internal/domain"
)

// AtApprovalDecision holds the commit of the transaction that approves a step.
func AtApprovalDecision() RelayPoint {
	return RelayPoint{
		table: "workflow_step_approvals", timing: triggerAfterUpdate, level: triggerRowLevel,
		when: "WHEN (NEW.status = 'approved')", atCommit: true,
	}
}

// AtWaitCreation holds the commit of the transaction that creates an event wait
// with an address to notify.
func AtWaitCreation() RelayPoint {
	return RelayPoint{
		table: "event_triggers", timing: "AFTER INSERT", level: triggerRowLevel,
		when: "WHEN (NEW.notify_url IS NOT NULL)", atCommit: true,
	}
}

// AtWaitClosing holds the commit of the transaction that moves an event wait to
// status.
func AtWaitClosing(status string) RelayPoint {
	return RelayPoint{
		table: "event_triggers", timing: triggerAfterUpdate, level: triggerRowLevel,
		when: "WHEN (NEW.status = '" + status + "')", atCommit: true,
	}
}

// SendEvent sends the event a wait is for.
func (s *Stack) SendEvent(ctx context.Context, eventKey string) error {
	status, err := s.post(ctx, "/v1/events/"+eventKey+"/send", "", map[string]any{bodyPayload: map[string]any{"ok": true}}, nil)
	if err != nil {
		return fmt.Errorf("send event %s: %w", eventKey, err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("send event %s: status %d", eventKey, status)
	}
	return nil
}

// ExpireWait moves a wait's deadline into the past, for the reaper to find.
func (s *Stack) ExpireWait(ctx context.Context, triggerID string) error {
	// The timer row is what the timer leader reads; the trigger's own expiry is
	// kept in step so both agree that the wait is over.
	return s.relayExec(ctx, `
		WITH due AS (
			UPDATE timers SET fire_at = now() - interval '1 second'
			WHERE kind = 'event_timeout' AND subject_id = $1
		)
		UPDATE event_triggers SET expires_at = now() - interval '1 second' WHERE id = $1`, triggerID)
}

// CreateWaitPipeline creates a pipeline of one step that waits for an event and
// tells notifyURL that it does.
func (s *Stack) CreateWaitPipeline(ctx context.Context, name, notifyURL string) (string, error) {
	if err := s.ensureProject(ctx); err != nil {
		return "", err
	}
	body := map[string]any{
		bodyProjectID: s.projectID,
		bodyName:      name,
		bodySlug:      name,
		bodySteps: []map[string]any{{
			bodyStepRef: "wait", "step_type": string(domain.WorkflowStepTypeWaitForEvent),
			"event_key": name + "-key", "event_timeout_secs": 3600, "event_notify_url": notifyURL,
		}},
	}
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v1/workflows/", "", body, &out)
	if err != nil {
		return "", fmt.Errorf("create wait pipeline %s: %w", name, err)
	}
	if status != http.StatusCreated || out.ID == "" {
		return "", fmt.Errorf("create wait pipeline %s: status %d", name, status)
	}
	return out.ID, nil
}

// NotifyReceiver records what an event wait's notify URL is sent.
type NotifyReceiver struct {
	URL string

	mu     sync.Mutex
	bodies []string
}

// StartNotifyReceiver serves a receiver until the stack ends.
func (s *Stack) StartNotifyReceiver() *NotifyReceiver {
	r := &NotifyReceiver{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(io.LimitReader(req.Body, maxBodyBytes))
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		r.mu.Lock()
		r.bodies = append(r.bodies, string(body))
		r.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	s.addCloser(server.Close)
	r.URL = server.URL
	return r
}

// Received returns the delivered bodies that name the wait.
func (r *NotifyReceiver) Received(triggerID string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(r.bodies), func(body string) bool {
		return !strings.Contains(body, triggerID)
	})
}

// WaitReceived waits until a notification of the wait arrived.
func (r *NotifyReceiver) WaitReceived(ctx context.Context, triggerID string, within time.Duration) error {
	_, _, err := relayWait(ctx, within, "the notification of "+triggerID,
		func(context.Context) (int, error) { return len(r.Received(triggerID)), nil },
		func(n int) bool { return n > 0 })
	return err
}

// Analytics reads what the stack's processes wrote to a ClickHouse server.
type Analytics struct{ client *clickhouse.Client }

// ReadAnalytics connects to the server the stack's processes were given.
func (s *Stack) ReadAnalytics(url, database string) (*Analytics, error) {
	client, err := clickhouse.New(clickhouse.Config{URL: url, Database: database, Enabled: true}, nil)
	if err != nil {
		return nil, fmt.Errorf("connect to analytics: %w", err)
	}
	s.addCloser(func() { _ = client.Close() })
	return &Analytics{client: client}, nil
}

// ApprovalRows counts the rows of the approval in the status, under the project.
func (a *Analytics) ApprovalRows(ctx context.Context, projectID, approvalID, status string) (int, error) {
	return a.count(ctx, `SELECT count() FROM workflow_approval_events
		WHERE project_id = ? AND approval_id = ? AND status = ?`, projectID, approvalID, status)
}

// WaitRows counts the rows of the event wait in the status, under the project.
func (a *Analytics) WaitRows(ctx context.Context, projectID, triggerID, status string) (int, error) {
	return a.count(ctx, `SELECT count() FROM event_trigger_events
		WHERE project_id = ? AND trigger_id = ? AND status = ?`, projectID, triggerID, status)
}

// WaitRow waits until the counter reports a row.
func (a *Analytics) WaitRow(ctx context.Context, within time.Duration, what string, counter func(context.Context) (int, error)) error {
	_, _, err := relayWait(ctx, within, what, counter, func(n int) bool { return n > 0 })
	return err
}

func (a *Analytics) count(ctx context.Context, query string, args ...any) (int, error) {
	row, err := a.client.QueryRow(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("read analytics: %w", err)
	}
	var n uint64
	if err := row.Scan(&n); err != nil {
		return 0, fmt.Errorf("read analytics: %w", err)
	}
	return int(n), nil
}
