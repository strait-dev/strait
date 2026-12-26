package approvals

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// EventEscalated is the notification event of an approval whose escalation list
// may now decide.
const EventEscalated = "approval.escalated"

// Notice is something that happened to an approval and that people are told.
type Notice struct {
	// Event is one of the approval notification events.
	Event    string
	Approval store.Approval
	// DecidedBy is the person who answered, empty when nobody did.
	DecidedBy string
}

// Channel carries approvals to people. Notify writes what the channel needs in
// the transaction of the change, so a notice exists exactly when the change does;
// what leaves the process goes out after the commit, from a row. The notices of
// one call belong to one project.
type Channel interface {
	// Name is stored with a decision that came in through the channel.
	Name() string
	// Decides reports whether an answer may come back through the channel. The
	// others only tell people to go and answer.
	Decides() bool
	Notify(ctx context.Context, q *store.Queries, scope store.ProjectScope, notices []Notice) error
}

// ChannelDashboard is the name of the dashboard channel.
const ChannelDashboard = "dashboard"

// Dashboard is the inbox of the dashboard. It reads the approvals themselves, so
// an approval is in it as soon as it exists and Notify has nothing to write.
type Dashboard struct{}

// Name implements Channel.
func (Dashboard) Name() string { return ChannelDashboard }

// Decides implements Channel.
func (Dashboard) Decides() bool { return true }

// Notify implements Channel.
func (Dashboard) Notify(context.Context, *store.Queries, store.ProjectScope, []Notice) error {
	return nil
}

// Notifications tells the project's notification channels (Slack, email, Discord,
// PagerDuty and webhook) through their delivery queue, which sends and retries each channel
// on its own. It is notice only: nobody can answer through it.
type Notifications struct{}

// Name implements Channel.
func (Notifications) Name() string { return "notification" }

// Decides implements Channel.
func (Notifications) Decides() bool { return false }

// Notify implements Channel.
func (Notifications) Notify(ctx context.Context, q *store.Queries, scope store.ProjectScope, notices []Notice) error {
	rows := make([]store.ApprovalNotice, 0, len(notices))
	for i := range notices {
		n := &notices[i]
		payload, err := json.Marshal(noticePayload(n))
		if err != nil {
			return fmt.Errorf("encode approval notice: %w", err)
		}
		rows = append(rows, store.ApprovalNotice{
			ApprovalID: n.Approval.ID,
			EventType:  n.Event,
			Payload:    payload,
			DedupeKey:  n.Event + ":" + n.Approval.ID,
		})
	}
	return q.QueueApprovalNotices(ctx, scope, rows)
}

// noticePayload is what a channel renders. It holds no reason code note and no
// input of the action: a channel may be read by people who cannot decide.
func noticePayload(n *Notice) map[string]any {
	a := &n.Approval
	payload := map[string]any{
		"approval_id": a.ID,
		"run_id":      a.RunID,
		"status":      a.State,
		"summary":     a.Summary,
	}
	for key, value := range map[string]string{
		"action_id": a.ActionID, "step_run_id": a.StepRunID, "reason_code": a.ReasonCode, "decided_by": n.DecidedBy,
	} {
		if value != "" {
			payload[key] = value
		}
	}
	if a.ExpiresAt != nil {
		payload["expires_at"] = a.ExpiresAt.UTC().Format(time.RFC3339)
	}
	return payload
}

var (
	_ Channel = Dashboard{}
	_ Channel = Notifications{}
)

// endEvent is the notification event of an approval that ended.
func endEvent(state string) string {
	if state == StateExpired {
		return domain.NotificationEventApprovalExpired
	}
	return domain.NotificationEventApprovalCompleted
}
