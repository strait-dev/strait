package store

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// A wait inside a branch of step.all or step.race belongs to that branch. A race that another branch won, or an
// all that failed under failFast, decided against the branch, and its waits take nothing more: an event a lost
// branch took would be gone for a later wait of the run (specs/workflowselect, rule 3). The save that decides the
// group closes the journal rows of the branches that lost; the waits are closed here, by the opening and by every
// transaction that resolves waits, both of which hold the attempt the save locks. A save that decides a group in
// a statement that began before an opening committed cannot see the opening's rows, so the resolver checks the
// branch again rather than trusting the journal row alone.
//
// The rule matches workflow_branch_lost (migration 000103): a branch path is segments <name>:<counter>:<label>,
// joined by "/", with %, / and : written %25, %2F and %3A, and the row that decides a group has the key of its
// name and counter in the path of its parent.

// branchCanceledError is the error of a journal row under a branch that lost.
var branchCanceledError = json.RawMessage(`{"type":"` + ErrorTypeBranchCanceled +
	`","message":"another branch decided","retry":false}`)

var branchCounter = regexp.MustCompile(`^(0|[1-9]\d{0,8})$`)

var branchUnescaper = strings.NewReplacer("%2F", "/", "%3A", ":", "%25", "%")

// workflowBranchGroup is one group around a step: the key of the row that decides it, and the label of the
// branch the step is in.
type workflowBranchGroup struct {
	key   uuid.UUID
	label string
}

// workflowBranchGroups returns the groups around a branch path, from the outermost in. A path that is not one
// has no groups, as workflow_branch_lost reads it.
func workflowBranchGroups(path string) []workflowBranchGroup {
	if path == "" {
		return nil
	}
	segments := strings.Split(path, "/")
	groups := make([]workflowBranchGroup, 0, len(segments))
	parent := ""
	for i, segment := range segments {
		parts := strings.Split(segment, ":")
		if len(parts) != 3 || !branchCounter.MatchString(parts[1]) {
			return groups
		}
		counter, err := strconv.Atoi(parts[1])
		if err != nil {
			return groups
		}
		groups = append(groups, workflowBranchGroup{
			key:   domain.StepKey(parent, branchUnescaper.Replace(parts[0]), counter),
			label: branchUnescaper.Replace(parts[2]),
		})
		if i == 0 {
			parent = segment
		} else {
			parent += "/" + segment
		}
	}
	return groups
}

// workflowBranchesLost reads which of the branch paths of a run lost a group around them. The attempt of the run
// is locked, so no save that decides a group runs beside the read.
func (q *Queries) workflowBranchesLost(ctx context.Context, runID string, paths []string) (map[string]bool, error) {
	groups := make(map[string][]workflowBranchGroup, len(paths))
	var keys []uuid.UUID
	for _, path := range paths {
		if _, ok := groups[path]; ok || path == "" {
			continue
		}
		groups[path] = workflowBranchGroups(path)
		for _, g := range groups[path] {
			keys = append(keys, g.key)
		}
	}
	lost := make(map[string]bool, len(groups))
	if len(keys) == 0 {
		return lost, nil
	}
	decisions, err := q.workflowGroupDecisions(ctx, runID, keys)
	if err != nil {
		return nil, err
	}
	for path, around := range groups {
		lost[path] = slices.ContainsFunc(around, func(g workflowBranchGroup) bool {
			d, ok := decisions[g.key]
			return ok && d.against(g.label)
		})
	}
	return lost, nil
}

// workflowGroupDecision is the row that decides a race or an all.
type workflowGroupDecision struct{ kind, state, decidedBy string }

// against reports whether the decision went against the branch label: a race another branch won, or an all that
// failed under failFast.
func (d workflowGroupDecision) against(label string) bool {
	return (d.kind == "race" && d.decidedBy != label) || (d.kind == "all" && d.state == StepStateFailed)
}

// workflowGroupDecisions reads the rows of races and alls of a run among keys.
func (q *Queries) workflowGroupDecisions(ctx context.Context, runID string, keys []uuid.UUID) (map[uuid.UUID]workflowGroupDecision, error) {
	rows, err := q.db.Query(ctx, `
		SELECT step_key, kind, state, COALESCE(decided_by, '') FROM workflow_run_steps
		WHERE run_id = $1::uuid AND step_key = ANY($2::uuid[]) AND kind IN ('race', 'all')`, runID, keys)
	if err != nil {
		return nil, fmt.Errorf("read the groups of branches: %w", err)
	}
	defer rows.Close()
	decisions := make(map[uuid.UUID]workflowGroupDecision)
	for rows.Next() {
		var (
			key uuid.UUID
			d   workflowGroupDecision
		)
		if err := rows.Scan(&key, &d.kind, &d.state, &d.decidedBy); err != nil {
			return nil, fmt.Errorf("read the groups of branches: %w", err)
		}
		decisions[key] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the groups of branches: %w", err)
	}
	return decisions, nil
}

// workflowWaitOfStep is an open wait with the state and branch of its journal row.
type workflowWaitOfStep struct {
	id, runID, branch, stepState string
	stepKey                      uuid.UUID
}

// CloseLostWorkflowWaits closes the open waits of locked runs whose journal row stopped waiting, or whose branch
// lost its group, before any of them takes an event or a result. A row of a lost branch that still waits fails
// with strait.branch_canceled, as the save that decided the group writes it. The child of a closed invoke is
// canceled after the commit.
func (q *Queries) CloseLostWorkflowWaits(ctx context.Context, runIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CloseLostWorkflowWaits")
	defer span.End()

	if len(runIDs) == 0 {
		return nil
	}
	rows, err := q.db.Query(ctx, `
		SELECT w.id::text, w.run_id::text, w.step_key, s.branch, s.state
		FROM workflow_run_waits w
		JOIN workflow_run_steps s ON s.run_id = w.run_id AND s.step_key = w.step_key
		WHERE w.run_id = ANY($1::uuid[]) AND w.state = 'open' AND (s.state <> 'waiting' OR s.branch <> '')
		ORDER BY w.run_id, w.id`, runIDs)
	if err != nil {
		return fmt.Errorf("read waits of branches: %w", err)
	}
	var waits []workflowWaitOfStep
	for rows.Next() {
		var w workflowWaitOfStep
		if err := rows.Scan(&w.id, &w.runID, &w.stepKey, &w.branch, &w.stepState); err != nil {
			rows.Close()
			return fmt.Errorf("read waits of branches: %w", err)
		}
		waits = append(waits, w)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read waits of branches: %w", err)
	}
	byRun := make(map[string][]workflowWaitOfStep)
	var order []string
	for _, w := range waits {
		if _, ok := byRun[w.runID]; !ok {
			order = append(order, w.runID)
		}
		byRun[w.runID] = append(byRun[w.runID], w)
	}
	for _, runID := range order {
		if err := q.closeLostWaitsOfRun(ctx, runID, byRun[runID]); err != nil {
			return err
		}
	}
	return nil
}

func (q *Queries) closeLostWaitsOfRun(ctx context.Context, runID string, waits []workflowWaitOfStep) error {
	paths := make([]string, 0, len(waits))
	for _, w := range waits {
		if w.stepState == StepStateWaiting {
			paths = append(paths, w.branch)
		}
	}
	lost, err := q.workflowBranchesLost(ctx, runID, paths)
	if err != nil {
		return err
	}
	var closing, failing []uuid.UUID
	for _, w := range waits {
		switch {
		case w.stepState != StepStateWaiting:
			closing = append(closing, w.stepKey)
		case lost[w.branch]:
			closing = append(closing, w.stepKey)
			failing = append(failing, w.stepKey)
		}
	}
	if len(closing) == 0 {
		return nil
	}
	// Waits before the journal (specs/workflowwaitlocks, rule 1).
	if err := q.closeSelectLosers(ctx, runID, closing); err != nil {
		return err
	}
	if len(failing) == 0 {
		return nil
	}
	if _, err := q.db.Exec(ctx, `
		UPDATE workflow_run_steps SET state = 'failed', error = $3::json, next_try_at = NULL
		WHERE run_id = $1::uuid AND step_key = ANY($2::uuid[]) AND state = 'waiting'`,
		runID, failing, string(branchCanceledError)); err != nil {
		return fmt.Errorf("fail the steps of a lost branch: %w", err)
	}
	return nil
}
