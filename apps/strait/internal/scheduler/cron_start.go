package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// The run of a pipeline or workflow is created by the module that owns it, in a transaction of that module, not in the
// one that took the schedule. Its fire is therefore claimed with a lease, started, kept, and only then is the schedule
// moved on. Every step can be repeated after a crash, and the transaction that creates the run checks that the
// schedule is still the one that was read (store.WithScheduleFire, specs/schedule-edits).

const cronCancelReason = "canceled by cron overlap policy: cancel_running"

// cronCreatedBy is the creator of a run that a schedule started.
const cronCreatedBy = "system:cron"

var (
	// errCronOverlap is a fire of a schedule that skips its time while a run is open.
	errCronOverlap = errors.New("the target has an open run and the schedule skips")
	// errNoWorkflowTrigger is a scheduler that was not given a WorkflowTrigger.
	errNoWorkflowTrigger = errors.New("no workflow trigger is set")
)

// cronStarter starts the run of one fire and applies its overlap policy.
type cronStarter interface {
	// refusal names why the time gets no run, or is "".
	refusal(ctx context.Context) (string, error)
	start(ctx context.Context) (runID string, err error)
	// cancelReplaced applies cancel_running once the run of the fire is there: it cancels the older open runs of the
	// target. It can run again after a crash, and a scheduler that fell behind cancels no newer run.
	cancelReplaced(ctx context.Context, runID string) error
}

func (cs *CronScheduler) starterOf(s *store.Schedule, fire cronFire, key string) cronStarter {
	if s.Key.Kind == store.ScheduleKindWorkflow {
		return &workflowStarter{cs: cs, schedule: s, key: key}
	}
	// A copy: schedules of one pipeline share what was read, and each has a policy of its own.
	pipeline := *s.Pipeline
	pipeline.CronOverlapPolicy = s.OverlapPolicy
	return &pipelineStarter{cs: cs, schedule: s, pipeline: &pipeline, fire: fire, key: key}
}

// startScheduledRun fires one time of a pipeline or workflow schedule. It reports whether the time is decided, and how
// when this call knows.
//
//nolint:cyclop,gocyclo,gocognit,maintidx // the fire claim, admission and its keep or drop stay in one function so the durability order reads top to bottom
func (cs *CronScheduler) startScheduledRun(ctx context.Context, s *store.Schedule, fire cronFire, now time.Time) (*store.ScheduleOutcome, bool) {
	// A trace of its own, linked to the pass, as traceJobFires gives a job.
	ctx, span := otel.Tracer("strait").Start(ctx, "cron.StartRun",
		trace.WithNewRoot(), trace.WithLinks(trace.LinkFromContext(ctx)),
		trace.WithAttributes(attribute.String(telemetry.SpanKeyKind, string(s.Key.Kind))))
	defer span.End()

	key := cronFireKey(s.Key.ID, fire.scheduledAt)
	log := slog.With("kind", s.Key.Kind, "target_id", s.Key.TargetID, "schedule_id", s.Key.ID, "project_id", s.ProjectID, "fire_key", key)
	failed := func(message string, err error) (*store.ScheduleOutcome, bool) {
		log.Error(message, "error", err)
		cs.recordCronTrigger(ctx, cronStatusError)
		return nil, false
	}
	starter := cs.starterOf(s, fire, key)
	// The claim is a lease until the fire is decided, so a fire a crash left
	// undecided is replayed.
	claimed, err := cs.store.TryAcquireCronFire(ctx, s.ProjectID, key, cronStartLease)
	if err != nil {
		return failed("cron fire claim failed", err)
	}
	runID, err := cs.store.GetCronFireRunID(ctx, s.ProjectID, s.Key.Kind, s.Key.TargetID, key)
	if err != nil {
		return failed("failed to look up the run of a cron fire", err)
	}
	if runID == "" && !claimed {
		// A live lease alone proves nothing: it can be that of a fire that failed or died, and that time must be
		// asked about again until the lease runs out.
		kept, err := cs.store.CronFireKept(ctx, s.ProjectID, key, cronStartLease)
		if err != nil {
			return failed("failed to look up cron fire claim", err)
		}
		return nil, kept
	}
	ttl := cronFireTTL(parseCronSchedule(s.Cron, s.Timezone), fire.scheduledAt, now)
	started := false
	if runID == "" {
		cs.recordCronDrift(ctx, fire)
		reason, err := starter.refusal(ctx)
		if err == nil && reason == "" {
			runID, err = starter.start(store.WithScheduleFire(ctx, store.ScheduleFire{
				ScheduleID: s.Key.ID, Name: s.Name, Seen: s.NextFireAt, Key: key,
			}))
			reason = cronDropReason(err)
		}
		switch {
		case reason != "":
			log.Info("skipping cron fire", "reason", reason, "error", err)
			return cs.dropScheduledRun(ctx, s, fire, key, reason, ttl)
		case errors.Is(err, store.ErrScheduleChanged):
			log.Info("schedule changed before its run was created; the time is planned again")
			return nil, false
		case errors.Is(err, domain.ErrCronFireAlreadyRun):
			// This fire outlived its claim, and the scheduler that took the claim over created the run.
			if runID, err = cs.store.GetCronFireRunID(ctx, s.ProjectID, s.Key.Kind, s.Key.TargetID, key); err != nil {
				return failed("failed to look up the run of a cron fire", err)
			}
		case err != nil:
			return failed("failed to start the run of a cron fire", err)
		default:
			started = true
		}
	}
	if started {
		cs.recordCronTrigger(ctx, cronStatusSuccess)
		log.Info("cron run started", "run_id", runID, "scheduled_at", fire.scheduledAt, "catch_up", fire.catchUp)
	}
	// The scheduler that made the run may have stopped before it canceled the others.
	if s.OverlapPolicy == domain.OverlapPolicyCancelRunning {
		if err := starter.cancelReplaced(ctx, runID); err != nil {
			log.Error("failed to cancel the runs a cron fire replaces", "error", err)
			return nil, false
		}
	}
	if claimed {
		if err := cs.store.KeepCronFire(ctx, s.ProjectID, key, ttl); err != nil {
			log.Warn("failed to keep cron fire claim", "error", err)
			return nil, false
		}
	}
	return &store.ScheduleOutcome{ScheduledAt: fire.scheduledAt, RunID: runID}, true
}

// cronPayloadFits reports whether the payload of a schedule passes the input schema its target has now.
func cronPayloadFits(kind store.ScheduleKind, schema, payload json.RawMessage) bool {
	return domain.CheckSchedulePayload(kind, schema, payload) == nil
}

// cronDropReason names why a start that failed decides its time without a run, or is "" for a failure to try again.
// A schedule of an archived environment lets its times pass: none is replayed when the environment is back.
func cronDropReason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, errCronOverlap):
		return domain.RejectedOverlapSkip
	case errors.Is(err, domain.ErrPipelineRunLimit), errors.Is(err, domain.ErrEnvironmentArchived), isCronAdmissionLimitError(err):
		return cronRejectReason(err)
	default:
		return ""
	}
}

// dropScheduledRun decides a fire that starts no run, recording why with the claim.
func (cs *CronScheduler) dropScheduledRun(ctx context.Context, s *store.Schedule, fire cronFire, key, reason string, ttl time.Duration) (*store.ScheduleOutcome, bool) {
	err := cs.store.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
		if err := cs.store.KeepCronFire(ctx, s.ProjectID, key, ttl); err != nil {
			return err
		}
		return runs.PublishRejections(ctx, tx, runs.Rejection{
			ProjectID: s.ProjectID, TargetType: string(s.Key.Kind), TargetID: s.Key.TargetID, Reason: reason, FireKey: key,
		})
	})
	if err != nil {
		slog.Warn("failed to record dropped cron fire", "schedule_id", s.Key.ID, "fire_key", key, "error", err)
		return nil, false
	}
	cs.recordCronTrigger(ctx, cronStatusSkipped)
	return &store.ScheduleOutcome{ScheduledAt: fire.scheduledAt, RefusedReason: reason}, true
}

// pipelineStarter starts the pipeline run of a fire.
type pipelineStarter struct {
	cs       *CronScheduler
	schedule *store.Schedule
	pipeline *domain.Pipeline
	fire     cronFire
	key      string
}

func (p *pipelineStarter) refusal(ctx context.Context) (string, error) {
	// cancel_running starts its run whatever is open: it cancels the open runs after.
	skips := p.pipeline.CronOverlapPolicy == domain.OverlapPolicySkip
	limited := p.pipeline.MaxConcurrentRuns > 0 && p.pipeline.CronOverlapPolicy != domain.OverlapPolicyCancelRunning
	if !skips && !limited {
		return "", nil
	}
	running, err := p.cs.store.CountRunningPipelineRuns(ctx, p.pipeline.ID)
	switch {
	case err != nil:
		return "", fmt.Errorf("count running pipeline runs: %w", err)
	case p.pipeline.MaxConcurrentRuns > 0 && running >= p.pipeline.MaxConcurrentRuns:
		return cronRejectReason(domain.ErrPipelineRunLimit), nil
	case skips && running > 0:
		return domain.RejectedOverlapSkip, nil
	default:
		return "", nil
	}
}

func (p *pipelineStarter) start(ctx context.Context) (string, error) {
	run, err := p.cs.pipelineTrigger.TriggerLoadedPipeline(ctx, p.pipeline, p.pipeline.ProjectID, p.schedule.Payload,
		domain.TriggerCron, nil, cronPipelineTags(p.key, p.fire))
	if err != nil || run == nil {
		return "", err
	}
	return run.ID, nil
}

func (p *pipelineStarter) cancelReplaced(ctx context.Context, _ string) error {
	if p.cs.pipelineCallback == nil {
		slog.Error("cannot cancel replaced pipeline runs without a pipeline engine", "pipeline_id", p.pipeline.ID)
		return nil
	}
	scope, err := store.NewProjectScope(p.pipeline.ProjectID)
	if err != nil {
		return err
	}
	replaced, err := p.cs.store.ListPipelineRunsReplacedByCronFire(ctx, scope, p.pipeline.ID, p.key)
	if err != nil || len(replaced) == 0 {
		return err
	}
	canceled, err := p.cs.pipelineCallback.EndRuns(ctx, scope, replaced, domain.PipelineRunEnd{
		Status: domain.WfStatusCanceled,
		Error:  cronCancelReason,
		Reason: "parent pipeline canceled by cron overlap policy",
	})
	if err == nil && len(canceled) > 0 {
		slog.Info("canceled active pipeline runs for cron fire", "pipeline_id", p.pipeline.ID, "canceled", len(canceled))
	}
	return err
}

// workflowStarter starts the workflow run of a fire.
type workflowStarter struct {
	cs       *CronScheduler
	schedule *store.Schedule
	key      string
}

// refusal answers what the trigger would refuse with an error of its own module. A change in between makes that
// trigger fail, and the time is asked about again.
func (w *workflowStarter) refusal(context.Context) (string, error) {
	workflow := w.schedule.Workflow
	if workflow.EnvironmentArchived {
		return domain.RejectedRefused, nil
	}
	if !cronPayloadFits(store.ScheduleKindWorkflow, workflow.InputSchema, w.schedule.Payload) {
		return domain.ScheduleRefusedPayload, nil
	}
	return "", nil
}

func (w *workflowStarter) start(ctx context.Context) (string, error) {
	if w.cs.workflowTrigger == nil {
		return "", errNoWorkflowTrigger
	}
	run, err := w.cs.workflowTrigger.TriggerScheduledWorkflow(ctx, WorkflowFire{
		ProjectID: w.schedule.ProjectID, WorkflowID: w.schedule.Key.TargetID, Payload: w.schedule.Payload,
		Key: w.key, CreatedBy: cronCreatedBy, Admit: w.admit,
	})
	if err != nil || run == nil {
		return "", err
	}
	return run.ID, nil
}

// admit holds the overlap policy and the limits every trigger of a workflow is held to, in the transaction that
// creates the run.
func (w *workflowStarter) admit(ctx context.Context, tx store.DBTX, projectID string) error {
	if w.schedule.OverlapPolicy == domain.OverlapPolicySkip {
		if err := w.refuseOverlap(ctx, tx, projectID); err != nil {
			return err
		}
	}
	quota, err := runs.TxProjectQuotas(ctx, tx, projectID)
	if err != nil {
		return fmt.Errorf("get cron project quota: %w", err)
	}
	admission := runs.Admission{Store: store.New(tx)}
	if err := admission.CheckCostBudget(ctx, projectID, quota); err != nil {
		return err
	}
	return admission.GuardProject(ctx, tx, projectID, quota)
}

// refuseOverlap answers errCronOverlap while the workflow has an open run. It holds the admission lock of the project
// until the transaction ends, so two schedules of the workflow that skip see each other's run.
func (w *workflowStarter) refuseOverlap(ctx context.Context, tx store.DBTX, projectID string) error {
	if err := store.SetAdmissionTimeouts(ctx, tx); err != nil {
		return err
	}
	if err := store.LockProjectsAdmission(ctx, tx, []string{projectID}); err != nil {
		return fmt.Errorf("acquire cron admission lock: %w", err)
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return err
	}
	open, err := store.New(tx).CountUnfinishedWorkflowRuns(ctx, scope, w.schedule.Key.TargetID)
	if err != nil {
		return err
	}
	if open > 0 {
		return errCronOverlap
	}
	return nil
}

func (w *workflowStarter) cancelReplaced(ctx context.Context, runID string) error {
	scope, err := store.NewProjectScope(w.schedule.ProjectID)
	if err != nil {
		return err
	}
	canceled, err := w.cs.store.CancelWorkflowRunsReplacedByCronFire(ctx, scope, w.schedule.Key.TargetID, runID, cronCancelReason)
	if err == nil && canceled > 0 {
		slog.Info("canceled active workflow runs for cron fire", "workflow_id", w.schedule.Key.TargetID, "canceled", canceled)
	}
	return err
}
