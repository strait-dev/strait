package pipelines

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

const (
	// handoffGroupLimit bounds how many step ends one transaction records, so that
	// the transaction, and the row locks it holds, stay short.
	handoffGroupLimit = 64
	// handoffGroupTimeout bounds the transaction of a group. The leader does not
	// record on its own context, which can end while the others still have time.
	handoffGroupTimeout = 10 * time.Second
	// handoffPatience is how long a step end waits for the group ahead of it before
	// it is recorded on its own: that group waits for a row another transaction
	// holds, or is a large one, and this end may have nothing to do with either.
	handoffPatience = 250 * time.Millisecond
	// handoffAloneLimit bounds the ends of one project that run out of patience at a
	// time. With the group, a project holds at most this many connections and one.
	handoffAloneLimit = 3
)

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

// handoffGroups records the step ends that arrive while another transaction is
// recording one, in one transaction. Every end of a step takes the lock of its
// pipeline run, so ends of one run queue behind each other: with a group, the
// ends that queued are recorded together, counted toward their dependents by one
// statement, and the steps they make ready start together. Under no load a group
// is one end and costs what a transaction of its own does.
//
// The caller that finds no group recording leads it: it records every end
// waiting, its own first, and then hands the next group to the first caller that
// waits. No goroutine is started. A group that cannot be recorded does not fail
// its callers together: each of them records its own end alone, as it would
// without a group.
//
// Each project has a queue of its own, so a project whose rows are held does not
// delay the others.
type handoffGroups struct {
	mu        sync.Mutex
	byProject map[string]*handoffQueue
}

// handoffQueue holds the step ends of one project. It exists while the project
// has an end being recorded.
type handoffQueue struct {
	pending []*handoffRequest
	leading bool
	alone   int
}

type handoffRequest struct {
	run    *domain.JobRun
	result chan handoffOutcome
	// leads is set, under the lock, once the caller was chosen to lead the next
	// group. A caller that no longer wants to has to hand that on.
	leads bool
}

// WithHandoffGroups makes the ends of steps that arrive together be recorded in
// one transaction.
func (s *StepCallback) WithHandoffGroups() *StepCallback {
	s.handoffs = &handoffGroups{byProject: make(map[string]*handoffQueue)}
	return s
}

// finishRun records the end of the step that run executed and advances its
// pipeline run.
func (s *StepCallback) finishRun(ctx context.Context, run *domain.JobRun) error {
	// A large result may need object storage, which a group does not wait for.
	if s.handoffs != nil && run.ResultRef == nil && s.effects == nil && !heldTransaction(ctx) {
		return s.handoffs.submit(ctx, s, run)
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

func (g *handoffGroups) submit(ctx context.Context, s *StepCallback, run *domain.JobRun) error {
	req := &handoffRequest{run: run, result: make(chan handoffOutcome, 1)}
	if g.join(req) {
		return g.lead(ctx, s, req)
	}
	patience := time.NewTimer(handoffPatience)
	defer patience.Stop()
	for {
		select {
		case outcome := <-req.result:
			switch outcome {
			case handoffRecorded:
				return nil
			case handoffLead:
				return g.lead(ctx, s, req)
			default:
				return s.finishRunAlone(ctx, run)
			}
		case <-ctx.Done():
			g.giveUp(req)
			return fmt.Errorf("wait for the step ends ahead: %w", ctx.Err())
		case <-patience.C:
			if g.leave(req) {
				return g.recordAlone(ctx, s, run)
			}
			patience.Reset(handoffPatience)
		}
	}
}

// join queues req and reports whether its caller leads the next group.
func (g *handoffGroups) join(req *handoffRequest) (leads bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	q := g.byProject[req.run.ProjectID]
	if q == nil {
		q = &handoffQueue{}
		g.byProject[req.run.ProjectID] = q
	}
	q.pending = append(q.pending, req)
	if q.leading {
		return false
	}
	q.leading = true
	return true
}

// leave takes req out of the queue so that its caller can record it alone. It
// reports false when a group has the end already, when its caller is about to
// lead, or when enough ends of the project are being recorded alone.
func (g *handoffGroups) leave(req *handoffRequest) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	q := g.byProject[req.run.ProjectID]
	if q == nil || req.leads || q.alone >= handoffAloneLimit || !q.drop(req) {
		return false
	}
	q.alone++
	return true
}

// recordAlone records the end of a caller that left the queue.
func (g *handoffGroups) recordAlone(ctx context.Context, s *StepCallback, run *domain.JobRun) error {
	defer func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		q := g.byProject[run.ProjectID]
		q.alone--
		g.forgetIdle(run.ProjectID, q)
	}()
	return s.finishRunAlone(ctx, run)
}

// giveUp takes req out of the queue for a caller whose context ended. A group
// that has the end already records it without the caller.
func (g *handoffGroups) giveUp(req *handoffRequest) {
	g.mu.Lock()
	var next *handoffRequest
	if q := g.byProject[req.run.ProjectID]; q != nil {
		q.drop(req)
		if req.leads {
			next = g.handOn(req.run.ProjectID, q)
		}
	}
	g.mu.Unlock()
	if next != nil {
		next.result <- handoffLead
	}
}

// drop removes req from the queue and reports whether it was there.
func (q *handoffQueue) drop(req *handoffRequest) bool {
	i := slices.Index(q.pending, req)
	if i < 0 {
		return false
	}
	q.pending = slices.Delete(q.pending, i, i+1)
	return true
}

// handOn chooses the caller that leads the next group, or ends the lead when
// nobody waits. The caller holds the lock and sends the choice once it let go.
func (g *handoffGroups) handOn(projectID string, q *handoffQueue) *handoffRequest {
	if len(q.pending) > 0 {
		q.pending[0].leads = true
		return q.pending[0]
	}
	q.leading = false
	g.forgetIdle(projectID, q)
	return nil
}

func (g *handoffGroups) forgetIdle(projectID string, q *handoffQueue) {
	if !q.leading && q.alone == 0 && len(q.pending) == 0 {
		delete(g.byProject, projectID)
	}
}

// take removes the group at the head of the project's queue.
func (g *handoffGroups) take(projectID string) []*handoffRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	q := g.byProject[projectID]
	if q == nil {
		return nil
	}
	n := min(len(q.pending), handoffGroupLimit)
	group := slices.Clone(q.pending[:n])
	q.pending = slices.Clone(q.pending[n:])
	return group
}

// lead records the group at the head of the queue, which holds req, and hands the
// queue on.
func (g *handoffGroups) lead(ctx context.Context, s *StepCallback, req *handoffRequest) (err error) {
	projectID := req.run.ProjectID
	group := g.take(projectID)
	trace.SpanFromContext(ctx).SetAttributes(attribute.Int("pipeline.handoff_group_size", len(group)))

	outcome := handoffAlone
	defer func() {
		// Whatever happens to the transaction, nobody keeps waiting.
		g.mu.Lock()
		next := g.handOn(projectID, g.byProject[projectID])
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

	groupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handoffGroupTimeout)
	defer cancel()
	runs := lo.Map(group, func(member *handoffRequest, _ int) *domain.JobRun { return member.run })
	if recordErr := s.recordHandoffs(groupCtx, runs); recordErr == nil {
		outcome = handoffRecorded
	} else {
		s.logger.Warn("pipeline step handoff group failed; recording its ends one at a time",
			"ends", len(group), "error", recordErr)
	}
	return nil
}

// recordHandoffs records the step ends of job runs of one project in one transaction.
func (s *StepCallback) recordHandoffs(ctx context.Context, runs []*domain.JobRun) error {
	s.prepareLeases(ctx, runs...)
	group := *s
	group.together = true
	return group.inTransition(ctx, func(ctx context.Context, s *StepCallback) error {
		return s.finishJobSteps(ctx, runs)
	})
}

// endRunsTogether is OnJobRunTerminal for at most handoffGroupLimit runs of one project, in one
// transaction. It reports false when that transaction failed and changed nothing, so that the
// caller hands over each run on its own.
func (s *StepCallback) endRunsTogether(ctx context.Context, runs []*domain.JobRun) bool {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.OnJobRunsTerminal",
		trace.WithAttributes(attribute.Int("pipeline.handoff_group_size", len(runs))))
	defer span.End()
	groupCtx, cancel := context.WithTimeout(ctx, handoffGroupTimeout)
	defer cancel()
	if err := s.recordHandoffs(groupCtx, runs); err != nil {
		s.logger.Warn("the step ends of a pass could not be recorded together; recording them one at a time",
			"ends", len(runs), "error", err)
		return false
	}
	// One release covers every run of a job.
	for _, run := range lo.UniqBy(runs, func(run *domain.JobRun) string { return run.JobID }) {
		s.tryReleaseDependencyRuns(ctx, run)
	}
	return true
}

// finishJobSteps is finishJobStep for many job runs in one transaction. A step
// already final is left as it is.
func (s *StepCallback) finishJobSteps(ctx context.Context, runs []*domain.JobRun) error {
	wfRuns, steps, err := s.store.LockPipelineStepsByJobRunIDs(ctx, lo.Uniq(lo.Map(runs, func(run *domain.JobRun, _ int) string { return run.ID })))
	if err != nil {
		return fmt.Errorf("lock pipeline steps of job runs: %w", err)
	}
	contexts := make(map[string]*wfCtx, len(wfRuns))
	for i := range wfRuns {
		wc, err := s.wfCtxFor(ctx, &wfRuns[i])
		if err != nil {
			return fmt.Errorf("load pipeline context: %w", err)
		}
		contexts[wfRuns[i].ID] = wc
	}
	byJobRun := lo.KeyBy(runs, func(run *domain.JobRun) string { return run.ID })

	finished := make([]finishedStep, 0, len(steps))
	for i := range steps {
		wc, run := contexts[steps[i].PipelineRunID], byJobRun[steps[i].JobRunID]
		if wc == nil || run == nil {
			continue
		}
		if steps[i].Status.IsTerminal() {
			s.wakeUndoOfStep(ctx, wc.run)
			continue
		}
		end, err := s.jobStepEnd(wc, run, &steps[i])
		if err != nil {
			return err
		}
		finished = append(finished, end)
	}
	return s.finishSteps(ctx, finished)
}
