package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// A wait inside a branch of step.all or step.race belongs to that branch. A race that another branch won, or an
// all that failed under failFast, decided against the branch, and its waits take nothing more: an event a lost
// branch took would be gone for a later wait of the run (specs/workflowselect, rule 3). The save that decides the
// group closes the journal rows of the branches that lost; the waits are closed here, by the opening and by every
// transaction that resolves waits, both of which hold the attempt the save locks. A save that decides a group in
// a statement that began before an opening committed cannot see the opening's rows, so the resolver checks the
// branch again rather than trusting the journal row alone.
//
// Which branch lost is read by workflow_branch_lost (migration 000106), the function the save that decides a
// group uses too, so the opening of a wait and the decision cannot read a branch path two ways.

// branchCanceledError is the error of a journal row under a branch that lost.
var branchCanceledError = json.RawMessage(`{"type":"` + ErrorTypeBranchCanceled +
	`","message":"another branch decided","retry":false}`)

// workflowBranchesLostSQL reads which of the branch paths of a run lost a group around them.
const workflowBranchesLostSQL = `SELECT b.path, workflow_branch_lost($1::uuid, b.path) FROM unnest($2::text[]) AS b(path)`

// scanWorkflowBranchesLost reads the answer of workflowBranchesLostSQL from a batch into lost.
func scanWorkflowBranchesLost(results pgx.BatchResults, lost map[string]bool) error {
	rows, err := results.Query()
	if err != nil {
		return fmt.Errorf("read the groups of branches: %w", err)
	}
	return collectWorkflowBranchesLost(rows, lost)
}

func collectWorkflowBranchesLost(rows pgx.Rows, lost map[string]bool) error {
	defer rows.Close()
	for rows.Next() {
		var (
			path   string
			isLost bool
		)
		if err := rows.Scan(&path, &isLost); err != nil {
			return fmt.Errorf("read the groups of branches: %w", err)
		}
		lost[path] = isLost
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the groups of branches: %w", err)
	}
	return nil
}

// workflowBranchesLost reads which of the branch paths of a run lost a group around them. The attempt of the run
// is locked, so no save that decides a group runs beside the read.
func (q *Queries) workflowBranchesLost(ctx context.Context, runID string, paths []string) (map[string]bool, error) {
	unique := make([]string, 0, len(paths))
	for _, path := range paths {
		if path != "" && !slices.Contains(unique, path) {
			unique = append(unique, path)
		}
	}
	lost := make(map[string]bool, len(unique))
	if len(unique) == 0 {
		return lost, nil
	}
	rows, err := q.db.Query(ctx, workflowBranchesLostSQL, runID, unique)
	if err != nil {
		return nil, fmt.Errorf("read the groups of branches: %w", err)
	}
	return lost, collectWorkflowBranchesLost(rows, lost)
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
	runs := make([]string, len(closing))
	for i := range runs {
		runs[i] = runID
	}
	if err := q.closeSelectLosers(ctx, runs, closing); err != nil {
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
