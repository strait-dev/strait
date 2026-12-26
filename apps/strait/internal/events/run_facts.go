package events

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// A webhook about a run says what kind of run it is, what it is a run of, and which run started it, and a subscription
// may ask for some kinds only, or only for the runs that no other run started. The events do not carry all of that, so
// a pass reads it for the runs that a subscription is to hear of.

// RunFacts is what a webhook says about a run beside its change.
type RunFacts struct {
	ProjectID string
	Kind      domain.RunKind
	// TargetID is the job, pipeline or workflow the run is of, and VersionID the version it runs. VersionID is empty
	// for a run that is pinned to none.
	TargetID  string
	VersionID string
	// ParentRunID is the run that started this one: the run that called it, the pipeline run of its step, or the run
	// whose cleanups it carries out. It is empty for a run that no other run started.
	ParentRunID string
}

// SubscriptionFilter narrows the run.* events a subscription gets. The zero value takes every run.
type SubscriptionFilter struct {
	// Kinds are the kinds of run it takes, and empty for all.
	Kinds []domain.RunKind
	// TopLevelOnly leaves out the runs that another run started.
	TopLevelOnly bool
}

// RunFactQueries are the reads a run.* webhook needs beside the run's own event.
type RunFactQueries interface {
	// ListRunFacts returns the facts of the runs. A run that is gone, or an id that is not a uuid, has no entry.
	ListRunFacts(ctx context.Context, system store.SystemScope, runIDs []string) (map[string]RunFacts, error)
	// ListSubscriptionFilters returns the filter of each subscription that has one.
	ListSubscriptionFilters(ctx context.Context, system store.SystemScope, subscriptionIDs []string) (map[string]SubscriptionFilter, error)
}

// takes reports whether the filter lets a run through. A run whose kind or parent the filter asks for, and that is gone,
// is not let through.
func (f SubscriptionFilter) takes(run RunFacts) bool {
	if len(f.Kinds) > 0 && !slices.Contains(f.Kinds, run.Kind) {
		return false
	}
	return !f.TopLevelOnly || (run.ProjectID != "" && run.ParentRunID == "")
}

// runTarget names what a run is a run of. It declares its fields in the order of their keys.
type runTarget struct {
	ID        string         `json:"id"`
	Kind      domain.RunKind `json:"kind"`
	VersionID string         `json:"version_id,omitempty"`
}

// runChange is a run of any kind entering a state.
type runChange struct {
	RunFacts

	RunID         string
	Attempt       int
	State         string
	FailureReason string
}

// runChange returns the change of state of a run that the event is about, whatever the kind of the run.
func (e *batchEvent) runChange() (runChange, bool) {
	change := runChange{RunFacts: e.facts}
	switch {
	case e.run != nil:
		change.RunID, change.Attempt, change.State = e.run.RunID, e.run.Attempt, e.run.State
		change.FailureReason = e.run.FailureReason
		change.Kind, change.TargetID = cmp.Or(change.Kind, e.run.Kind), cmp.Or(change.TargetID, e.run.JobID)
	case e.pipeline != nil && !e.pipeline.undoChange:
		change.RunID, change.State = e.pipeline.PipelineRunID, string(e.pipeline.State)
		change.FailureReason = string(e.pipeline.FailureReason)
		change.Kind, change.TargetID = domain.RunKindPipeline, e.pipeline.PipelineID
		// A pipeline run is never tried again: a replay is a new run.
		change.Attempt = 1
	default:
		return runChange{}, false
	}
	return change, true
}

// jobID is the job of the run, or "" for a run that is of no job.
func (c runChange) jobID() string {
	switch c.Kind {
	case domain.RunKindJob, domain.RunKindExternal, "":
		return c.TargetID
	default:
		return ""
	}
}

// target names what the run is of. It is nil when that is not known: the run is gone.
func (c runChange) target() *runTarget {
	if c.Kind == "" || c.TargetID == "" {
		return nil
	}
	return &runTarget{ID: c.TargetID, Kind: c.Kind, VersionID: c.VersionID}
}

// filteredRun is the run of an event that a subscription's filter applies to: one with a run.* type.
func (e *batchEvent) filteredRun() string {
	if e.held != nil {
		return e.held.RunID
	}
	change, _ := e.runChange()
	return change.RunID
}

// filterByRun reads, once for the pass, the runs that a subscription is to hear of and the filters of those
// subscriptions, and takes from each event the subscriptions whose filter leaves its run out.
func filterByRun(ctx context.Context, tx Store, events []*batchEvent) error {
	var runIDs, subscriptionIDs []string
	for _, e := range events {
		if runID := e.filteredRun(); runID != "" && len(e.hooks) > 0 {
			runIDs = append(runIDs, runID)
			for _, hook := range e.hooks {
				subscriptionIDs = append(subscriptionIDs, hook.target.ID)
			}
		}
	}
	if len(runIDs) == 0 {
		return nil
	}
	slices.Sort(runIDs)
	slices.Sort(subscriptionIDs)
	facts, err := tx.ListRunFacts(ctx, relayScope, slices.Compact(runIDs))
	if err != nil {
		return fmt.Errorf("load the runs of webhooks: %w", err)
	}
	filters, err := tx.ListSubscriptionFilters(ctx, relayScope, slices.Compact(subscriptionIDs))
	if err != nil {
		return fmt.Errorf("load subscription filters: %w", err)
	}
	for _, e := range events {
		if runID := e.filteredRun(); runID != "" && len(e.hooks) > 0 {
			e.filterHooks(facts[runID], filters)
		}
	}
	return nil
}

// filterHooks keeps the facts of the event's run and the subscriptions whose filter takes it. The run id comes out of
// the payload, so a run of another project says nothing.
func (e *batchEvent) filterHooks(facts RunFacts, filters map[string]SubscriptionFilter) {
	if facts.ProjectID == e.event.ProjectID {
		e.facts = facts
	}
	run := e.facts
	switch {
	case e.pipeline != nil:
		run.Kind = domain.RunKindPipeline
	case e.held != nil:
		run.Kind = domain.RunKindWorkflow
	}
	e.hooks = lo.Filter(e.hooks, func(hook hookMatch, _ int) bool { return filters[hook.target.ID].takes(run) })
}
