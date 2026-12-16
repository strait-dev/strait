package workflows

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// LeaseStore finds and ends the calls of workflow runs whose lease ran out.
type LeaseStore interface {
	ListStaleWorkflowCalls(ctx context.Context, threshold time.Duration) ([]store.StaleWorkflowCall, error)
	GetWorkflowCallRun(ctx context.Context, runID string) (*store.WorkflowCallRun, error)
	EndStaleWorkflowCall(ctx context.Context, scope store.ProjectScope, call store.StaleWorkflowCall, threshold time.Duration, decide func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error)
}

var _ LeaseStore = (*store.Queries)(nil)

// errLeaseLost is the error of a call whose lease ran out: its process died, or it was cut off from Strait.
var errLeaseLost = errors.New("the call stopped renewing its lease")

// maxLeaseFailures is how many calls in a row the sweep may fail to end before it leaves the rest to its next pass.
const maxLeaseFailures = 5

// LeaseSweep ends the calls of workflow runs whose lease ran out (specs/workflowcall, LeaseOut): as a failed call,
// counted as empty when its claim saved nothing (rule 5), or as a pause when one was asked for (rule 4).
type LeaseSweep struct {
	db     LeaseStore
	now    func() time.Time
	random func() float64
}

// NewLeaseSweep returns the sweep over db.
func NewLeaseSweep(db LeaseStore) *LeaseSweep {
	return &LeaseSweep{db: db, now: time.Now, random: rand.Float64}
}

// SweepWorkflowLeases ends every call whose lease ran out, and returns how many runs it moved. threshold is the
// lease of an attempt that has none of its own. A call that renewed its lease since the list, or whose run moved on, is left alone.
func (s *LeaseSweep) SweepWorkflowLeases(ctx context.Context, threshold time.Duration) (int, error) {
	calls, err := s.db.ListStaleWorkflowCalls(ctx, threshold)
	if err != nil {
		return 0, fmt.Errorf("sweep workflow leases: %w", err)
	}
	moved, failures := 0, 0
	for _, call := range calls {
		if ctx.Err() != nil || failures >= maxLeaseFailures {
			break
		}
		move, err := s.endStale(ctx, call, threshold)
		if err != nil {
			failures++
			slog.ErrorContext(ctx, "failed to end a workflow call whose lease ran out; leaving it for the next pass",
				"run_id", call.RunID, "claim", call.Claim, "error", err)
			continue
		}
		failures = 0
		if move.To == "" {
			continue
		}
		moved++
		slog.WarnContext(ctx, "workflow call ended after its lease ran out", "run_id", call.RunID, "claim", call.Claim,
			"to", move.To)
	}
	return moved, ctx.Err()
}

func (s *LeaseSweep) endStale(ctx context.Context, call store.StaleWorkflowCall, threshold time.Duration) (store.WorkflowCallMove, error) {
	run, err := s.db.GetWorkflowCallRun(ctx, call.RunID)
	if errors.Is(err, store.ErrRunNotFound) {
		return store.WorkflowCallMove{}, nil
	}
	if err != nil {
		return store.WorkflowCallMove{}, err
	}
	if run.Claim != call.Claim || run.State != domain.RunStateRunning {
		return store.WorkflowCallMove{}, nil
	}
	scope, err := store.NewProjectScope(call.ProjectID)
	if err != nil {
		return store.WorkflowCallMove{}, err
	}
	d := s.decider(run)
	return s.db.EndStaleWorkflowCall(ctx, scope, call, threshold, d.decide)
}

// decider decides the end of a call that lost its lease as the engine decides a call that crashed.
func (s *LeaseSweep) decider(run *store.WorkflowCallRun) decider {
	policy, err := parseRetryPolicy(run.Retry)
	if err != nil {
		// A registered policy was checked when it was saved, so this is a run of an old version: use the default.
		policy, _ = parseRetryPolicy(nil)
	}
	return decider{
		end:    CallEnd{Failure: errLeaseLost, FailureReason: domain.FailureReasonCrash},
		policy: policy, now: s.now(), random: s.random(), gone: run.VersionGone,
	}
}
