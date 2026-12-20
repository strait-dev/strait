package runs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// A bulk request over runs of several kinds is one transaction. It takes the locks of all its runs before it moves
// the first one, in one order between the kinds (specs/bulk-kinds).

// bulkOrder is the order the kinds of a bulk request are taken in.
var bulkOrder = []domain.RunKind{domain.RunKindPipeline, domain.RunKindJob, domain.RunKindWorkflow}

// BulkCancel is what a bulk cancel did to one run.
type BulkCancel struct {
	Outcome

	// Err is nil for a run that is canceled now, *InvalidStatusError for one that had ended another way, and
	// ErrRunNotFound for one outside the scope. As in Cancel, a run that was canceled before has Changed false.
	Err error
}

// BulkReplay is what a bulk replay made of one run.
type BulkReplay struct {
	Replay

	// Err is why no run was made of it. The other runs of the request are not held back by it.
	Err error
}

// CancelAll cancels the runs of the scope among runIDs, whatever their kinds, and answers for each of runIDs in
// order. Either every unfinished run of the request is canceled or none is.
func (c *Controls) CancelAll(ctx context.Context, scope store.TenantScope, runIDs []string, by Request) ([]BulkCancel, error) {
	if utf8.RuneCountInString(by.Reason) > MaxReasonLen {
		return nil, ErrReasonTooLong
	}
	ids := lo.Uniq(runIDs)
	found, err := c.findAll(ctx, scope, ids)
	if err != nil {
		return nil, err
	}
	answers := make(map[string]BulkCancel, len(ids))
	if len(cancelable(found)) == 0 {
		answerCancels(answers, found, nil)
		return cancelAnswers(answers, runIDs), nil
	}
	err = c.cfg.Store.RunInTx(ctx, func(ctx context.Context, _ *store.Queries) error {
		clear(answers)
		open := cancelable(found)
		if err := c.cfg.Locks.LockCancel(ctx, open[0].Project, idsOf(open, isPipeline), idsOf(open, notPipeline)); err != nil {
			return fmt.Errorf("lock the runs of a bulk cancel: %w", err)
		}
		// What the runs are under the locks decides, not what they were before.
		held, err := c.findAll(ctx, scope, ids)
		if err != nil {
			return err
		}
		below, err := c.cancelKinds(ctx, cancelable(held), by)
		if err != nil {
			return err
		}
		after, err := c.findAll(ctx, scope, ids)
		if err != nil {
			return err
		}
		answerCancels(answers, held, after)
		for id, count := range below {
			answer := answers[id]
			answer.Below = count
			answers[id] = answer
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("cancel runs: %w", err)
	}
	return cancelAnswers(answers, runIDs), nil
}

// cancelKinds cancels the unfinished runs kind by kind, and then what is left below those that were canceled before. It
// returns how many runs that was, by the id of the canceled run.
func (c *Controls) cancelKinds(ctx context.Context, list []Ref, by Request) (map[string]int64, error) {
	canceled, open := lo.FilterReject(list, func(run Ref, _ int) bool { return run.Status.IsFinal() })
	byKind := lo.GroupBy(open, func(run Ref) domain.RunKind { return run.Kind })
	for _, kind := range bulkOrder {
		if len(byKind[kind]) == 0 {
			continue
		}
		err := c.kinds[kind].CancelAll(ctx, byKind[kind], by) //nolint:nilaway // NewControls has every kind.
		if err != nil {
			return nil, err
		}
	}
	below := make(map[string]int64, len(canceled))
	for _, run := range canceled {
		out, err := c.kinds[run.Kind].Cancel(ctx, run, by) //nolint:nilaway // NewControls has every kind.
		if err != nil {
			return nil, err
		}
		below[run.ID] = out.Below
	}
	return below, nil
}

// answerCancels compares the runs before and after the cancel.
func answerCancels(answers map[string]BulkCancel, before, after map[string]Ref) {
	for id, run := range before {
		answer := BulkCancel{Outcome: outcome(run, run.Status)}
		if now, ok := after[id]; ok {
			answer.Outcome = outcome(run, now.Status)
		}
		if answer.To != domain.RunStateCanceled {
			answer.Err = &InvalidStatusError{Status: answer.To, Operation: OperationCancel}
		}
		answers[id] = answer
	}
}

func cancelAnswers(answers map[string]BulkCancel, runIDs []string) []BulkCancel {
	return lo.Map(runIDs, func(id string, _ int) BulkCancel {
		if answer, ok := answers[id]; ok {
			return answer
		}
		return BulkCancel{Outcome: missing(id), Err: ErrRunNotFound}
	})
}

// ReplayAll replays the runs of the scope among runIDs and answers for each of runIDs in order. A run named twice is
// replayed once. A run that can not be replayed keeps its reason and does not hold the others back. An error of the
// request as a whole, such as a deadlock, makes no run.
func (c *Controls) ReplayAll(ctx context.Context, scope store.TenantScope, runIDs []string, req ReplayRequest) ([]BulkReplay, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	ids := lo.Uniq(runIDs)
	found, err := c.findAll(ctx, scope, ids)
	if err != nil {
		return nil, err
	}
	// An ended run never moves, so what was read before the locks still holds.
	ended := lo.Filter(lo.Values(found), func(run Ref, _ int) bool { return run.Status.IsFinal() })
	sortForReplay(ended)
	answers, err := c.replayEnded(ctx, ended, req)
	if err != nil {
		return nil, fmt.Errorf("replay runs: %w", err)
	}
	return lo.Map(runIDs, func(id string, _ int) BulkReplay {
		if answer, ok := answers[id]; ok {
			return answer
		}
		run, ok := found[id]
		if !ok {
			return BulkReplay{Replay: refused(Ref{ID: id}), Err: ErrRunNotFound}
		}
		return BulkReplay{Replay: refused(run), Err: &InvalidStatusError{Status: run.Status, Operation: OperationReplay}}
	}), nil
}

// replayEnded replays the ended runs in one transaction, in their order, and answers for each by id.
func (c *Controls) replayEnded(ctx context.Context, ended []Ref, req ReplayRequest) (map[string]BulkReplay, error) {
	if len(ended) == 0 {
		return map[string]BulkReplay{}, nil
	}
	answers := make(map[string]BulkReplay, len(ended))
	err := c.cfg.Store.RunInTx(ctx, func(ctx context.Context, _ *store.Queries) error {
		clear(answers)
		if err := c.lockReplays(ctx, ended); err != nil {
			return err
		}
		for _, run := range ended {
			answer, err := c.replayItem(ctx, run, req)
			if err != nil {
				return err
			}
			answers[run.ID] = answer
		}
		return nil
	})
	return answers, err
}

// replayItem replays one run in a savepoint. It returns an error only when the whole request has to stop.
func (c *Controls) replayItem(ctx context.Context, run Ref, req ReplayRequest) (BulkReplay, error) {
	var made Replay
	err := c.cfg.Store.RunInTx(ctx, func(ctx context.Context, _ *store.Queries) error {
		var err error
		made, err = c.replay(ctx, run, req)
		return err
	})
	switch {
	case err == nil:
		return BulkReplay{Replay: made}, nil
	case store.IsTxConflict(err), ctx.Err() != nil:
		return BulkReplay{}, err
	default:
		return BulkReplay{Replay: refused(run), Err: err}, nil
	}
}

func missing(id string) Outcome { return Outcome{RunID: id} }

func refused(run Ref) Replay {
	return Replay{Kind: run.Kind, TargetID: run.TargetID, OriginalID: run.ID, From: run.Status}
}

// lockReplays takes what the replays of the runs lock beside each other: the admission lock of the project when a
// limit counts one of them, the pipeline runs, the dead letters and then the run limits of the pipelines.
func (c *Controls) lockReplays(ctx context.Context, ended []Ref) error {
	project := ended[0].Project
	pipelineRuns, others := idsOf(ended, isPipeline), idsOf(ended, notPipeline)
	if len(others) > 0 {
		if err := c.lockAdmission(ctx, project, others); err != nil {
			return err
		}
	}
	if len(pipelineRuns) > 0 {
		if err := c.cfg.Locks.LockReplayRows(ctx, project, pipelineRuns); err != nil {
			return fmt.Errorf("lock pipeline runs to replay: %w", err)
		}
	}
	if len(others) > 0 {
		if err := c.cfg.Store.LockDeadLetterRuns(ctx, project, others); err != nil {
			return err
		}
	}
	if len(pipelineRuns) > 0 {
		if err := c.cfg.Locks.LockReplayLimits(ctx, project, pipelineRuns); err != nil {
			return fmt.Errorf("lock the run limits of pipelines to replay: %w", err)
		}
	}
	return nil
}

// lockAdmission takes the admission lock of the project when a limit counts the replay of any of the runs. It waits
// as long as the request may, not only as long as a trigger does: another bulk replay holds the lock for all of its
// runs.
func (c *Controls) lockAdmission(ctx context.Context, project store.ProjectScope, runIDs []string) error {
	quota, err := c.cfg.Quotas(ctx, project.ProjectID())
	if err != nil {
		return fmt.Errorf("load project quota: %w", err)
	}
	if !NeedsTransaction(nil, quota) {
		limited, err := c.cfg.Store.HasRateLimitedJob(ctx, project, runIDs)
		if err != nil || !limited {
			return err
		}
	}
	tx, ok := store.TxFromContext(ctx)
	if !ok {
		return errors.New("lock project admission: no transaction")
	}
	if err := store.LockProjectAdmission(ctx, tx, project.ProjectID()); err != nil {
		return fmt.Errorf("lock project admission: %w", err)
	}
	return nil
}

// sortForReplay puts pipeline runs first, by pipeline, and then the others by id.
func sortForReplay(runs []Ref) {
	slices.SortFunc(runs, func(a, b Ref) int {
		if isPipeline(a) != isPipeline(b) {
			return lo.Ternary(isPipeline(a), -1, 1)
		}
		if isPipeline(a) {
			return cmp.Or(cmp.Compare(a.TargetID, b.TargetID), cmp.Compare(a.ID, b.ID))
		}
		return cmp.Compare(a.ID, b.ID)
	})
}

func isPipeline(run Ref) bool  { return run.Kind == domain.RunKindPipeline }
func notPipeline(run Ref) bool { return !isPipeline(run) }

// cancelable returns the runs that have not ended and those that are canceled, by id.
func cancelable(found map[string]Ref) []Ref {
	open := lo.Filter(lo.Values(found), func(run Ref, _ int) bool {
		return !run.Status.IsFinal() || run.Status == domain.RunStateCanceled
	})
	slices.SortFunc(open, func(a, b Ref) int { return cmp.Compare(a.ID, b.ID) })
	return open
}

func idsOf(runs []Ref, want func(Ref) bool) []string {
	return lo.FilterMap(runs, func(run Ref, _ int) (string, bool) { return run.ID, want(run) })
}
