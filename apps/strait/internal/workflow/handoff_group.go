package workflow

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"strait/internal/domain"
	storepkg "strait/internal/store"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// handoffGroupLimit bounds how many step ends one transaction records, so that
// the transaction, and the row locks it holds, stay short.
const handoffGroupLimit = 64

// handoffStore is the part of the callback store that records many step ends in
// one transaction. A store without it records each end in a transaction of its
// own.
type handoffStore interface {
	LockWorkflowStepsByJobRunIDs(ctx context.Context, jobRunIDs []string) ([]domain.WorkflowRun, []domain.WorkflowStepRun, error)
}

type handoffOutcome int

const (
	// handoffRecorded is a step end that the group's transaction recorded.
	handoffRecorded handoffOutcome = iota
	// handoffAlone is a step end the group did not record, which its caller records
	// in a transaction of its own.
	handoffAlone
	// handoffLead hands the caller the next group to record.
	handoffLead
)

// handoffGroup records the step ends that arrive while another transaction is
// recording one, in one transaction. Every end of a step takes the lock of its
// workflow run, so ends of one run queue behind each other: with a group, the
// ends that queued are recorded together, counted toward their dependents by one
// statement, and the steps they make ready start together. Under no load a group
// is one end and costs what a transaction of its own does.
//
// The caller that finds no group recording leads it: it records every end
// waiting, its own first, and then hands the next group to the first caller that
// waits. No goroutine is started, and a caller records with its own context. A
// group that cannot be recorded does not fail its callers together: each of them
// records its own end alone, as it would without a group.
type handoffGroup struct {
	mu      sync.Mutex
	pending []*handoffRequest
	leading bool
}

type handoffRequest struct {
	run    *domain.JobRun
	result chan handoffOutcome
}

// WithHandoffGroups makes the ends of steps that arrive together be recorded in
// one transaction. It takes effect with a store that records many step ends.
func (s *StepCallback) WithHandoffGroups() *StepCallback {
	s.handoffs = &handoffGroup{}
	return s
}

// finishRun records the end of the step that run executed and advances its
// workflow run.
func (s *StepCallback) finishRun(ctx context.Context, run *domain.JobRun) error {
	if s.handoffs != nil && s.effects == nil {
		if _, ok := s.store.(handoffStore); ok && !heldTransaction(ctx) {
			return s.handoffs.submit(ctx, s, run)
		}
	}
	return s.finishRunAlone(ctx, run)
}

func (s *StepCallback) finishRunAlone(ctx context.Context, run *domain.JobRun) error {
	s.prepareLeases(ctx, run)
	return s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		return s.finishJobStep(ctx, run)
	})
}

func heldTransaction(ctx context.Context) bool {
	_, held := storepkg.TxFromContext(ctx)
	return held
}

func (g *handoffGroup) submit(ctx context.Context, s *StepCallback, run *domain.JobRun) error {
	req := &handoffRequest{run: run, result: make(chan handoffOutcome, 1)}
	g.mu.Lock()
	g.pending = append(g.pending, req)
	if g.leading {
		g.mu.Unlock()
		switch <-req.result {
		case handoffRecorded:
			return nil
		case handoffLead:
			return g.lead(ctx, s, req)
		default:
			return s.finishRunAlone(ctx, run)
		}
	}
	g.leading = true
	g.mu.Unlock()
	return g.lead(ctx, s, req)
}

// lead records the group at the head of the queue, which holds req, and hands the
// queue on.
func (g *handoffGroup) lead(ctx context.Context, s *StepCallback, req *handoffRequest) (err error) {
	g.mu.Lock()
	n := min(len(g.pending), handoffGroupLimit)
	group := slices.Clone(g.pending[:n])
	g.pending = slices.Clone(g.pending[n:])
	g.mu.Unlock()

	trace.SpanFromContext(ctx).SetAttributes(attribute.Int("workflow.handoff_group_size", len(group)))

	outcome := handoffAlone
	defer func() {
		// Whatever happens to the transaction, nobody keeps waiting.
		g.mu.Lock()
		var next *handoffRequest
		if len(g.pending) > 0 {
			next = g.pending[0]
		} else {
			g.leading = false
		}
		g.mu.Unlock()
		for _, member := range group {
			if member != req {
				member.result <- outcome
			}
		}
		if next != nil {
			next.result <- handoffLead
		}
		if outcome != handoffRecorded {
			err = s.finishRunAlone(ctx, req.run)
		}
	}()

	if recordErr := s.recordHandoffs(ctx, group); recordErr == nil {
		outcome = handoffRecorded
	} else {
		s.logger.Warn("workflow step handoff group failed; recording its ends one at a time",
			"ends", len(group), "error", recordErr)
	}
	return nil
}

// recordHandoffs records the ends of the group's job runs in one transaction.
func (s *StepCallback) recordHandoffs(ctx context.Context, group []*handoffRequest) error {
	runs := lo.Map(group, func(req *handoffRequest, _ int) *domain.JobRun { return req.run })
	s.prepareLeases(ctx, runs...)
	return s.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		return s.finishJobSteps(ctx, runs)
	})
}

// finishJobSteps is finishJobStep for many job runs in one transaction. A step
// already final is left as it is.
func (s *StepCallback) finishJobSteps(ctx context.Context, runs []*domain.JobRun) error {
	locker, ok := s.store.(handoffStore)
	if !ok {
		return fmt.Errorf("workflow store cannot record step ends together")
	}
	wfRuns, steps, err := locker.LockWorkflowStepsByJobRunIDs(ctx, lo.Uniq(lo.Map(runs, func(run *domain.JobRun, _ int) string { return run.ID })))
	if err != nil {
		return fmt.Errorf("lock workflow steps of job runs: %w", err)
	}
	contexts := make(map[string]*wfCtx, len(wfRuns))
	for i := range wfRuns {
		wc, err := s.wfCtxFor(ctx, &wfRuns[i])
		if err != nil {
			return fmt.Errorf("load workflow context: %w", err)
		}
		contexts[wfRuns[i].ID] = wc
	}
	byJobRun := lo.KeyBy(runs, func(run *domain.JobRun) string { return run.ID })

	finished := make([]finishedStep, 0, len(steps))
	for i := range steps {
		wc, run := contexts[steps[i].WorkflowRunID], byJobRun[steps[i].JobRunID]
		if wc == nil || run == nil || steps[i].Status.IsTerminal() {
			continue
		}
		finished = append(finished, s.jobStepEnd(wc, run, &steps[i]))
	}
	return s.finishSteps(ctx, finished)
}
