// Package approvals asks a person to say yes or no before something goes on, and
// waits for the answer. See README.md.
package approvals

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
)

// The states of an approval. It leaves pending once, and never comes back.
const (
	StatePending  = "pending"
	StateApproved = "approved"
	StateRejected = "rejected"
	// StateExpired is the end of an approval nobody answered in time.
	StateExpired = "expired"
	// StateCanceled is the end of an approval whose run ended first.
	StateCanceled = "canceled"
)

// Approval and Decision are stored as they are.
type (
	Approval = store.Approval
	Decision = store.ApprovalDecision
	Run      = store.ApprovalRun
)

// Outcome is an approval that ended and whose run has to go on.
type Outcome struct {
	Approval Approval
	// Decision is the answer of a person, nil when the timeout ended the approval.
	Decision *Decision
}

// Approved reports whether what waited may go on.
func (o Outcome) Approved() bool { return o.Approval.State == StateApproved }

// Runs is how the owner of the runs takes part in an approval. Its transaction
// locks the runs first, always in the same order, and the approvals of a run are
// only written under that lock: a run that ends and an answer to its approval can
// then neither both win nor wait for each other.
type Runs interface {
	// InTx runs fn in one transaction, and may run it again after a conflict.
	InTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error
}

// Tx is one transaction of the owner of the runs.
type Tx interface {
	// Queries are bound to the transaction.
	Queries() *store.Queries
	// LockRuns locks the runs until the transaction ends and returns those that
	// have not ended.
	LockRuns(ctx context.Context, runs []Run) ([]Run, error)
	// Wake makes each run go on with its outcome. It is called once for an
	// approval, in the transaction that ends it, and never for one that was
	// canceled.
	Wake(ctx context.Context, outcomes []Outcome) error
}

// Service answers, ends and lists approvals. New makes one.
type Service struct {
	permission string
	reads      *store.Queries
	runs       Runs
	channels   []Channel
	refused    func(ctx context.Context, entry *domain.AuditEvent) error
}

// Config is what New needs. Every field but RecordRefusal is required.
type Config struct {
	// Permission is the permission an answer takes.
	Permission string
	// Reads are the queries outside a transaction.
	Reads *store.Queries
	Runs  Runs
	// Channels are told about every approval.
	Channels []Channel
	// RecordRefusal writes the Record entry of an answer by somebody who may not
	// give it. Without it the entry is written in a transaction of the runs, which a
	// caller whose own transaction ends with the refusal would lose.
	RecordRefusal func(ctx context.Context, entry *domain.AuditEvent) error
}

// New returns a Service.
func New(c Config) (*Service, error) {
	if c.Permission == "" || c.Reads == nil || c.Runs == nil || len(c.Channels) == 0 {
		return nil, errors.New("approvals: permission, reads, runs and channels are required")
	}
	return &Service{
		permission: c.Permission, reads: c.Reads, runs: c.Runs, channels: append([]Channel(nil), c.Channels...),
		refused: c.RecordRefusal,
	}, nil
}

// notify tells every channel. The notices are grouped by project because a
// channel writes under one scope.
func (s *Service) notify(ctx context.Context, q *store.Queries, notices []Notice) error {
	byProject := map[string][]Notice{}
	var projects []string
	for i := range notices {
		id := notices[i].Approval.ProjectID
		if _, ok := byProject[id]; !ok {
			projects = append(projects, id)
		}
		byProject[id] = append(byProject[id], notices[i])
	}
	for _, id := range projects {
		scope, err := store.NewProjectScope(id)
		if err != nil {
			return fmt.Errorf("notify: %w", err)
		}
		for _, channel := range s.channels {
			if err := channel.Notify(ctx, q, scope, byProject[id]); err != nil {
				return fmt.Errorf("notify channel %s: %w", channel.Name(), err)
			}
		}
	}
	return nil
}

// The Record actions of an approval.
const (
	ActionRequested    = "approval.requested"
	ActionApproved     = "approval.approved"
	ActionRejected     = "approval.rejected"
	ActionExpired      = "approval.expired"
	ActionAutoApproved = "approval.auto_approved"
	ActionCanceled     = "approval.canceled"
	ActionEscalated    = "approval.escalated"
	// ActionRefused is an answer by somebody who may not give it.
	ActionRefused = "approval.decision_refused"
)

const (
	actorSystem     = "system"
	actorTypeSystem = "system"
)

// entry is one Record entry about an approval. details adds to what every entry
// of an approval holds.
func entry(action, actorID, actorType string, a *Approval, details map[string]any) (*domain.AuditEvent, error) {
	data := map[string]any{"run_id": a.RunID, "state": a.State}
	if a.ActionID != "" {
		data["action_id"] = a.ActionID
	}
	if a.StepRunID != "" {
		data["step_run_id"] = a.StepRunID
	}
	if a.ReasonCode != "" {
		data["reason_code"] = a.ReasonCode
	}
	maps.Copy(data, details)
	encoded, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("encode record entry: %w", err)
	}
	return &domain.AuditEvent{
		ProjectID: a.ProjectID, EnvironmentID: a.EnvironmentID,
		ActorID: actorID, ActorType: actorType, Action: action,
		ResourceType: "approval", ResourceID: a.ID, Details: encoded,
	}, nil
}

// writeRecord appends the entries. It comes last in every transaction: the append
// locks the end of the project's chain until the commit.
func writeRecord(ctx context.Context, q *store.Queries, entries []*domain.AuditEvent) error {
	if len(entries) == 0 {
		return nil
	}
	return record.AppendWithCommit(ctx, q, entries...)
}
