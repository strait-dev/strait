//go:build crash

package crash

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"strait/internal/domain"
)

// RunState is one run row as the invariant checker sees it.
type RunState struct {
	ID         string
	Status     domain.RunStateName
	Attempt    int
	TriggerKey string
}

// Report is what the invariant checker found for every run of the stack's
// project. The database is the source of truth: a run counts as created when
// its row exists, whether or not the trigger response reached the harness.
type Report struct {
	// Accepted is how many runs a trigger response returned to the harness.
	Accepted int
	// Created is how many run rows the project has.
	Created int
	// Finished is how many run rows reached a terminal state.
	Finished int
	// ByStatus counts run rows per state.
	ByStatus map[domain.RunStateName]int
	// Missing lists accepted run IDs that have no row: lost runs.
	Missing []string
	// NotFinished lists runs that never reached a terminal state.
	NotFinished []RunState
	// NotCompleted lists runs that reached a terminal state other than the
	// ones the check allows: completed by default (see AllowStatuses and
	// AllowAnyTerminal). A run that failed, expired, timed out, or
	// went to the dead letter queue is finished, but it is not what a scenario
	// that says its runs complete expects.
	NotCompleted []RunState
	// DuplicateTriggers lists trigger keys that created more than one run.
	DuplicateTriggers map[string]int
	// CompletedWithoutEffect lists completed runs whose key has no effect at
	// the endpoint.
	CompletedWithoutEffect []string
	// RepeatedEffects counts effects beyond the first per key. An endpoint that
	// dedupes (EndpointConfig.Dedupe) applies one effect per key by design, so
	// a repeat can only show in RepeatedCallKeys there.
	RepeatedEffects map[string]int
	// UnknownEffects lists endpoint keys that match no run.
	UnknownEffects []string
	// Calls is how many calls the endpoints received. RepeatedCalls is how many
	// of them dispatched a key again after a call for it was already answered
	// with success, and RepeatedCallKeys counts those per key. A retry after an
	// injected failure is not a repeat. A test that claims a run is dispatched
	// once asserts RepeatedCallKeys is empty; a test that claims an idempotent
	// outcome under kills asserts on RepeatedEffects and the effects ledger,
	// because a kill after the call legitimately dispatches it again.
	Calls            int
	RepeatedCalls    int
	RepeatedCallKeys map[string]int
	// MaxAttempt is the highest attempt number any run reached.
	MaxAttempt int
	// RecoveryTime is how long WaitFinished waited for every run to finish.
	RecoveryTime time.Duration
}

// Lost reports the runs that were accepted or created and never finished.
func (r Report) Lost() int { return len(r.Missing) + len(r.NotFinished) }

// Problems lists every broken invariant in plain words. Empty means the run
// set is whole: no run lost, every run finished and completed (unless the
// check allowed other states), one run per trigger key, and one effect per
// key with a completed run. It does not count repeated calls: see
// RepeatedCallKeys.
func (r Report) Problems() []string {
	var out []string
	if len(r.Missing) > 0 {
		out = append(out, fmt.Sprintf("%d accepted runs have no row (lost): %v", len(r.Missing), head(r.Missing)))
	}
	if len(r.NotFinished) > 0 {
		ids := make([]string, 0, len(r.NotFinished))
		for _, s := range r.NotFinished {
			ids = append(ids, fmt.Sprintf("%s=%s", s.ID, s.Status))
		}
		out = append(out, fmt.Sprintf("%d runs did not finish: %v", len(r.NotFinished), head(ids)))
	}
	if r.Created != r.Finished {
		out = append(out, fmt.Sprintf("created %d runs but %d finished", r.Created, r.Finished))
	}
	if len(r.NotCompleted) > 0 {
		ids := make([]string, 0, len(r.NotCompleted))
		for _, s := range r.NotCompleted {
			ids = append(ids, fmt.Sprintf("%s=%s", s.ID, s.Status))
		}
		out = append(out, fmt.Sprintf("%d runs finished without completing: %v", len(r.NotCompleted), head(ids)))
	}
	if len(r.DuplicateTriggers) > 0 {
		out = append(out, fmt.Sprintf("%d trigger keys created more than one run: %v", len(r.DuplicateTriggers), r.DuplicateTriggers))
	}
	if len(r.CompletedWithoutEffect) > 0 {
		out = append(out, fmt.Sprintf("%d completed runs have no effect at the endpoint: %v", len(r.CompletedWithoutEffect), head(r.CompletedWithoutEffect)))
	}
	if len(r.RepeatedEffects) > 0 {
		out = append(out, fmt.Sprintf("%d keys have more than one effect: %v", len(r.RepeatedEffects), r.RepeatedEffects))
	}
	if len(r.UnknownEffects) > 0 {
		out = append(out, fmt.Sprintf("%d endpoint keys match no run: %v", len(r.UnknownEffects), head(r.UnknownEffects)))
	}
	return out
}

// String is a one-paragraph summary for test logs and the coverage notes.
func (r Report) String() string {
	statuses := slices.Sorted(maps.Keys(r.ByStatus))
	parts := make([]string, 0, len(statuses))
	for _, s := range statuses {
		parts = append(parts, fmt.Sprintf("%s=%d", s, r.ByStatus[s]))
	}
	return fmt.Sprintf("accepted=%d created=%d finished=%d lost=%d [%s] calls=%d repeated_calls=%d max_attempt=%d recovery=%s",
		r.Accepted, r.Created, r.Finished, r.Lost(), strings.Join(parts, " "), r.Calls, r.RepeatedCalls, r.MaxAttempt, r.RecoveryTime.Round(time.Millisecond))
}

func head(ids []string) []string {
	if len(ids) > 10 {
		return ids[:10]
	}
	return ids
}

// CheckOption changes which terminal states a check accepts.
type CheckOption func(*checkOptions)

type checkOptions struct {
	allowed     map[domain.RunStateName]bool
	anyTerminal bool
}

func newCheckOptions(opts []CheckOption) checkOptions {
	o := checkOptions{allowed: map[domain.RunStateName]bool{domain.RunStateCompleted: true}}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// accepts reports whether a run that finished in status is what the check
// expects.
func (o checkOptions) accepts(status domain.RunStateName) bool {
	return o.anyTerminal || o.allowed[status]
}

// AllowStatuses accepts runs that finish in these states as well as completed.
// A scenario that expects some runs to fail, such as a job whose calls always
// fail into the dead letter queue, names them.
func AllowStatuses(statuses ...domain.RunStateName) CheckOption {
	return func(o *checkOptions) {
		for _, st := range statuses {
			o.allowed[st] = true
		}
	}
}

// AllowAnyTerminal accepts every terminal state. Use it only for a scenario
// whose bar is "every run finishes", such as runs that lose their whole attempt
// budget to kills.
func AllowAnyTerminal() CheckOption {
	return func(o *checkOptions) { o.anyTerminal = true }
}

func allTerminal(runs []RunState) bool {
	return !slices.ContainsFunc(runs, func(r RunState) bool { return !r.Status.IsFinal() })
}

// WaitFinished polls until every run of the project is terminal or timeout
// passes, then checks the invariants. accepted maps each trigger key to the
// run ID the trigger returned. Every finished run must have completed unless
// opts allow its state.
func (s *Stack) WaitFinished(ctx context.Context, accepted map[string]string, timeout time.Duration, opts ...CheckOption) (Report, error) {
	runs, took, err := pollUntil(ctx, timeout, s.Runs, allTerminal)
	if err != nil {
		return Report{}, err
	}
	rep := s.check(runs, accepted, newCheckOptions(opts))
	rep.RecoveryTime = took
	return rep, nil
}

// Runs reads every job run of the stack's project.
func (s *Stack) Runs(ctx context.Context) ([]RunState, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT r.id, r.state, r.attempt, COALESCE(r.payload->>'key', r.idempotency_key, '')
		FROM runs r
		WHERE r.project_id = $1 AND r.kind <> 'pipeline'`, s.ProjectID())
	if err != nil {
		return nil, fmt.Errorf("read runs: %w", err)
	}
	defer rows.Close()
	var out []RunState
	for rows.Next() {
		var st RunState
		var status string
		if err := rows.Scan(&st.ID, &status, &st.Attempt, &st.TriggerKey); err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}
		st.Status = domain.RunStateName(status)
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read runs: %w", err)
	}
	return out, nil
}

//nolint:cyclop,gocognit,gocyclo,maintidx // crash harness: one scenario read top to bottom, proved only by the kill suite
func (s *Stack) check(runs []RunState, accepted map[string]string, opts checkOptions) Report {
	runs = s.dropExcluded(runs)
	rep := Report{
		Accepted:          len(accepted),
		Created:           len(runs),
		ByStatus:          make(map[domain.RunStateName]int),
		DuplicateTriggers: make(map[string]int),
		RepeatedEffects:   make(map[string]int),
		RepeatedCallKeys:  make(map[string]int),
	}
	byID := make(map[string]RunState, len(runs))
	perTrigger := make(map[string]int)
	for _, r := range runs {
		byID[r.ID] = r
		rep.ByStatus[r.Status]++
		rep.MaxAttempt = max(rep.MaxAttempt, r.Attempt)
		switch {
		case !r.Status.IsFinal():
			rep.NotFinished = append(rep.NotFinished, r)
		case opts.accepts(r.Status):
			rep.Finished++
		default:
			rep.Finished++
			rep.NotCompleted = append(rep.NotCompleted, r)
		}
		if r.TriggerKey != "" {
			perTrigger[r.TriggerKey]++
		}
	}
	for key, n := range perTrigger {
		if n > 1 {
			rep.DuplicateTriggers[key] = n
		}
	}
	for _, id := range accepted {
		if _, ok := byID[id]; !ok {
			rep.Missing = append(rep.Missing, id)
		}
	}
	slices.Sort(rep.Missing)

	endpoints := s.allEndpoints()
	effects := make(map[string]int)
	for _, e := range endpoints {
		for key, n := range e.Effects() {
			if s.isExcluded(key) {
				continue
			}
			effects[key] += n
		}
	}
	for key, n := range effects {
		if _, ok := byID[key]; !ok {
			rep.UnknownEffects = append(rep.UnknownEffects, key)
		}
		if n > 1 {
			rep.RepeatedEffects[key] = n - 1
		}
	}
	slices.Sort(rep.UnknownEffects)
	for _, r := range runs {
		if r.Status == domain.RunStateCompleted && effects[r.ID] == 0 {
			rep.CompletedWithoutEffect = append(rep.CompletedWithoutEffect, r.ID)
		}
	}
	slices.Sort(rep.CompletedWithoutEffect)

	answered := make(map[string]bool)
	for _, e := range endpoints {
		for _, c := range e.Calls() {
			if s.isExcluded(c.Key) {
				continue
			}
			rep.Calls++
			if c.Key == "" {
				continue
			}
			if answered[c.Key] {
				rep.RepeatedCalls++
				rep.RepeatedCallKeys[c.Key]++
			}
			if c.Status >= 200 && c.Status < 300 {
				answered[c.Key] = true
			}
		}
	}
	return rep
}
