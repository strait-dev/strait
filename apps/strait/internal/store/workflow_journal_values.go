package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// WorkflowValueMissing means a step of the save names a large value that the run did not upload and does not own,
// that is gone, or whose size or hash is not the one stored. Nothing was saved.
const WorkflowValueMissing WorkflowSaveVerdict = "value_missing"

// errWorkflowValueRefused rolls back the transaction of a save whose value cannot be taken.
var errWorkflowValueRefused = errors.New("a step names a value the run cannot use")

// SaveWorkflowStepsTakingValues saves one save whose steps name large values, and makes the run the owner of each
// value a fresh row names, in the same transaction (design.md section 8 item 6, specs/bigvalue Take). The run must
// have uploaded the value or own it already, in its own project, and the reference must have the size and hash that
// were stored; otherwise nothing is saved and the verdict is WorkflowValueMissing.
//
// The save goes alone rather than in a group: a value that cannot be taken rolls back the whole transaction, which
// must not take the saves of other calls with it. The attempt row is locked by the save statement before any value
// is locked, the order of EndWorkflowCall and ResolveWorkflowWaits (specs/lockorder). A row that was there before
// keeps its first result, so its value was taken by the save that wrote it, and a repeat takes nothing.
func (q *Queries) SaveWorkflowStepsTakingValues(ctx context.Context, save WorkflowSave) (WorkflowSaveAnswer, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SaveWorkflowStepsTakingValues")
	defer span.End()
	refs, ok := workflowResultRefs(save)
	if !ok {
		return WorkflowSaveAnswer{Verdict: WorkflowValueMissing}, nil
	}
	// A lone save names one project, so it runs under the row level security of that project, which the statement
	// checks against the run as well.
	bound := q.boundTo(save.ProjectID)
	saves := []WorkflowSave{save}
	answers := make([]WorkflowSaveAnswer, 1)
	err := bound.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		answers[0] = WorkflowSaveAnswer{}
		return tx.saveTakingValues(ctx, saves, refs, answers)
	})
	switch {
	case errors.Is(err, errWorkflowValueRefused):
		return WorkflowSaveAnswer{Verdict: WorkflowValueMissing}, nil
	case err != nil:
		return WorkflowSaveAnswer{}, fmt.Errorf("save workflow steps taking values: %w", err)
	}
	if err := bound.nameRefusedSaves(ctx, saves, answers); err != nil {
		return WorkflowSaveAnswer{}, err
	}
	return answers[0], nil
}

// workflowResultRefs reads the reference of each step of the save that has one, by index, or false when one does
// not read.
func workflowResultRefs(save WorkflowSave) ([]*domain.ValueRef, bool) {
	refs := make([]*domain.ValueRef, len(save.Steps))
	for i := range save.Steps {
		if save.Steps[i].ResultRef == nil {
			continue
		}
		var ref domain.ValueRef
		if err := json.Unmarshal(save.Steps[i].ResultRef, &ref); err != nil {
			return nil, false
		}
		refs[i] = &ref
	}
	return refs, true
}

// saveTakingValues is the transaction of SaveWorkflowStepsTakingValues: the save statement, then the take of the
// values its fresh rows name.
func (q *Queries) saveTakingValues(ctx context.Context, saves []WorkflowSave, refs []*domain.ValueRef, answers []WorkflowSaveAnswer) error {
	if err := q.saveWorkflowRound(ctx, saves, []int{0}, answers); err != nil {
		return err
	}
	if answers[0].Verdict != WorkflowSaved {
		return nil
	}
	taken := make([]domain.ValueRef, 0, len(refs))
	for i, ref := range refs {
		if ref != nil && answers[0].Steps[i].Fresh {
			taken = append(taken, *ref)
		}
	}
	run := RunValueOwner(saves[0].ProjectID, saves[0].RunID)
	err := TakeBigValues(ctx, q.db, run, []ValueOwner{run}, taken...)
	if err != nil && bigValueRefused(err) {
		return errWorkflowValueRefused
	}
	return err
}
