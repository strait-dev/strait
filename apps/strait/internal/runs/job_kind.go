package runs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// JobKindStore is what controlling job runs reads and writes.
type JobKindStore interface {
	GetRunScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.JobRun, error)
	UpdateRunStatusScoped(ctx context.Context, scope store.TenantScope, id string, from, to domain.RunStateName, fields map[string]any) error
	KeepRunPaused(ctx context.Context, scope store.TenantScope, runID string) (bool, error)
	CancelDescendantsOfRunsScoped(ctx context.Context, scope store.TenantScope, parentIDs []string, finishedAt time.Time, reason string) (store.CanceledDescendants, error)
	GetJobScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.Job, error)
	GetJobAtVersionScoped(ctx context.Context, scope store.ProjectScope, jobID string, version int) (*domain.Job, error)
	GetRunCheckpointBySequence(ctx context.Context, scope store.ProjectScope, runID string, sequence int) (*domain.RunCheckpoint, error)
	ReplayDeadLetter(ctx context.Context, scope store.TenantScope, runID string, audit *domain.AuditEvent, enqueue func(context.Context, store.DBTX) error) error
}

var _ JobKindStore = (*store.Queries)(nil)

// JobCanceler cancels job runs with the runs below them and what their end does to pipeline steps and to runs that
// wait for their jobs. The step callback of pipelines is it.
type JobCanceler interface {
	CancelJobRun(ctx context.Context, scope store.TenantScope, id string, from domain.RunStateName, finishedAt time.Time, reason string) (int64, error)
	CancelJobRuns(ctx context.Context, scope store.TenantScope, ids []string, finishedAt time.Time, reason string) ([]store.BulkCancelResult, error)
	ReleaseDependents(ctx context.Context, jobIDs ...string)
}

// JobKindConfig is what a JobKind needs. Every field but DefaultTTL is required.
type JobKindConfig struct {
	Store    JobKindStore
	Canceler JobCanceler
	Replays  ReplayFinder
	// Admission holds the limits of a replay, and its Queue takes the new run.
	Admission Admission
	Quotas    QuotaReader
	// MayRunVersion refuses a replay on a version of the job that calls another endpoint than the job does now,
	// when the caller may not send the secrets of the job there.
	MayRunVersion func(ctx context.Context, job, versioned *domain.Job) error
	// DefaultTTL is the start deadline of a replay of a job that sets none.
	DefaultTTL time.Duration
}

// JobKind controls job runs.
type JobKind struct{ cfg JobKindConfig }

var _ Kind = (*JobKind)(nil)

// NewJobKind returns the kind of job runs.
func NewJobKind(cfg JobKindConfig) (*JobKind, error) {
	if cfg.Store == nil || cfg.Canceler == nil || cfg.Replays == nil || cfg.Admission.Store == nil || cfg.Admission.Queue == nil ||
		cfg.Quotas == nil || cfg.MayRunVersion == nil {
		return nil, errors.New("job runs need a store, a canceler, a replay finder, an admission with its queue, quotas and a version check")
	}
	return &JobKind{cfg: cfg}, nil
}

const (
	// cancelAttempts is how often a cancel reads a run that moved on meanwhile.
	cancelAttempts = 3

	reasonParentCanceled = "parent run canceled"

	fieldStartedAt  = "started_at"
	fieldFinishedAt = "finished_at"
	fieldMetadata   = "metadata"
)

// CancelReason is the error a canceled run keeps.
func (r Request) CancelReason() string {
	return cmp.Or(strings.TrimSpace(r.Reason), DefaultCancelReason)
}

// Cancel implements Kind.
func (k *JobKind) Cancel(ctx context.Context, run Ref, by Request) (Outcome, error) {
	for attempt := 1; ; attempt++ {
		if run.Status.IsFinal() {
			return k.cancelEnded(ctx, run)
		}
		below, err := k.cfg.Canceler.CancelJobRun(ctx, run.Scope, run.ID, run.Status, time.Now(), by.CancelReason())
		if err == nil {
			out := outcome(run, domain.RunStateCanceled)
			out.Below = below
			return out, nil
		}
		if !errors.Is(err, store.ErrRunConflict) {
			return Outcome{}, fmt.Errorf("cancel job run: %w", err)
		}
		// The run may have ended or moved on since it was read, for example a queued run a worker claimed.
		current, readErr := k.cfg.Store.GetRunScoped(ctx, run.Scope, run.ID)
		if readErr != nil {
			return Outcome{}, fmt.Errorf("read job run to cancel: %w", readErr)
		}
		if current.Status == run.Status || attempt >= cancelAttempts && !current.Status.IsFinal() {
			return Outcome{}, fmt.Errorf("cancel job run: %w", err)
		}
		run.Status = current.Status
	}
}

// CancelAll implements Kind.
func (k *JobKind) CancelAll(ctx context.Context, runs []Ref, by Request) error {
	if len(runs) == 0 {
		return nil
	}
	ids := lo.Map(runs, func(run Ref, _ int) string { return run.ID })
	if _, err := k.cfg.Canceler.CancelJobRuns(ctx, runs[0].Scope, ids, time.Now(), by.CancelReason()); err != nil {
		return fmt.Errorf("cancel job runs: %w", err)
	}
	return nil
}

// Pause implements Kind.
func (k *JobKind) Pause(ctx context.Context, run Ref, _ Request) (Outcome, error) {
	switch run.Status {
	case domain.RunStatePaused:
		// A run that a budget holds stays paused from now on, until a person resumes it.
		kept, err := k.cfg.Store.KeepRunPaused(ctx, run.Scope, run.ID)
		if err != nil {
			return Outcome{}, fmt.Errorf("keep job run paused: %w", err)
		}
		out := outcome(run, run.Status)
		out.Changed = kept
		return out, nil
	case domain.RunStateRunning:
		return k.move(ctx, run, domain.RunStatePaused, map[string]any{fieldMetadata: map[string]string{}})
	default:
		return Outcome{}, &InvalidStatusError{Status: run.Status, Operation: OperationPause}
	}
}

// Resume implements Kind.
func (k *JobKind) Resume(ctx context.Context, run Ref, _ Request) (Outcome, error) {
	_, err := k.reachedJob(ctx, run)
	if err != nil && !errors.Is(err, store.ErrJobNotFound) {
		return Outcome{}, err
	}
	if run.Status != domain.RunStatePaused {
		return Outcome{}, &InvalidStatusError{Status: run.Status, Operation: OperationResume}
	}
	return k.move(ctx, run, domain.RunStateQueued, map[string]any{
		fieldStartedAt: nil, fieldFinishedAt: nil, fieldMetadata: map[string]string{},
	})
}

// Replay implements Kind. A job run starts from the beginning. The second replay of a
// dead letter is refused before any limit counts it, and again under the lock of the dead letter.
func (k *JobKind) Replay(ctx context.Context, run Ref, req ReplayRequest) (Replay, error) {
	if req.From != ReplayFromStart {
		return Replay{}, ErrNotSupportedByKind
	}
	original, err := k.cfg.Store.GetRunScoped(ctx, run.Scope, run.ID)
	if err != nil {
		return Replay{}, fmt.Errorf("get run to replay: %w", err)
	}
	if !original.Status.IsFinal() {
		return Replay{}, &InvalidStatusError{Status: original.Status, Operation: OperationReplay}
	}
	if original.Status.IsDeadLetter() {
		if err := k.alreadyReplayed(ctx, run); err != nil {
			return Replay{}, err
		}
	}
	job, err := k.replayJob(ctx, run, original, req.Version)
	if err != nil {
		return Replay{}, err
	}
	input, err := k.replayPayload(ctx, run, original, req.Checkpoint)
	if err != nil {
		return Replay{}, err
	}
	// Priority, tags and the concurrency key carry over, so a replay counts against the same limit. The
	// idempotency key does not: a replay is a request of its own.
	replay := NewRun(job, Spec{
		Run: domain.JobRun{
			ReplayOfRunID:  original.ID,
			Payload:        input.value,
			PayloadRef:     input.ref,
			TriggeredBy:    domain.TriggerReplay,
			Priority:       original.Priority,
			ConcurrencyKey: original.ConcurrencyKey,
			Tags:           original.Tags,
			VersionNamed:   true,
			CreatedBy:      req.CreatedBy,
			Metadata:       req.Metadata,
			DebugMode:      req.Checkpoint > 0,
		},
		JobDefaults: true,
		DefaultTTL:  k.cfg.DefaultTTL,
	})
	if err := k.create(ctx, run, original, job, replay); err != nil {
		if errors.Is(err, store.ErrRunAlreadyReplayed) {
			err = cmp.Or(k.alreadyReplayed(ctx, run), err)
		}
		return Replay{}, fmt.Errorf("replay job run: %w", err)
	}
	return Replay{
		RunID: replay.ID, Kind: domain.RunKindJob, TargetID: job.ID,
		OriginalID: original.ID, From: original.Status,
	}, nil
}

// alreadyReplayed is an *AlreadyReplayedError when a run replays the dead letter.
func (k *JobKind) alreadyReplayed(ctx context.Context, run Ref) error {
	first, err := k.cfg.Replays.FirstReplayOf(ctx, run.Scope, run.ID)
	if err != nil {
		return fmt.Errorf("look up the replay of a dead letter: %w", err)
	}
	if first != "" {
		return &AlreadyReplayedError{ReplayID: first}
	}
	return nil
}

// create enqueues the replay under the limits a trigger of the job passes. The admission lock comes before every
// lock of the replay (specs/bulk-item-locks, AdmitFirst).
func (k *JobKind) create(ctx context.Context, run Ref, original *domain.JobRun, job *domain.Job, replay *domain.JobRun) error {
	quota, err := k.cfg.Quotas(ctx, job.ProjectID)
	if err != nil {
		return fmt.Errorf("load project quota: %w", err)
	}
	if err := k.cfg.Admission.CheckCostBudget(ctx, job.ProjectID, quota); err != nil {
		return err
	}
	queue := k.cfg.Admission.Queue
	return k.cfg.Admission.Guard(ctx, job, quota, func(ctx context.Context, tx store.DBTX) error {
		if original.Status.IsDeadLetter() {
			return k.cfg.Store.ReplayDeadLetter(ctx, run.Scope, original.ID, nil, func(ctx context.Context, tx store.DBTX) error {
				return queue.EnqueueInTx(ctx, tx, replay)
			})
		}
		if tx != nil {
			return queue.EnqueueInTx(ctx, tx, replay)
		}
		return queue.Enqueue(ctx, replay)
	})
}

// replayJob returns the job as the replay runs it: on the version of the original, or on the newer one asked for.
func (k *JobKind) replayJob(ctx context.Context, run Ref, original *domain.JobRun, version int) (*domain.Job, error) {
	job, err := k.reachedJob(ctx, run)
	if errors.Is(err, store.ErrJobNotFound) {
		return nil, ErrReplayTargetMissing
	}
	if err != nil {
		return nil, err
	}
	if !job.Enabled {
		return nil, ErrReplayTargetDisabled
	}
	if job.EnvironmentArchived() {
		return nil, domain.ErrEnvironmentArchived
	}
	if version == 0 {
		version = original.JobVersion
	}
	if version < original.JobVersion {
		return nil, fmt.Errorf("%w: the version is the run's or a newer one", ErrInvalidReplay)
	}
	if version == 0 || version == job.Version {
		return job, nil
	}
	versioned, err := k.cfg.Store.GetJobAtVersionScoped(ctx, run.Project, job.ID, version)
	if err != nil {
		return nil, fmt.Errorf("read job version: %w", err)
	}
	if err := k.cfg.MayRunVersion(ctx, job, versioned); err != nil {
		return nil, err
	}
	pinned := *job
	pinned.Version, pinned.VersionID = versioned.Version, versioned.VersionID
	pinned.PayloadSchema = versioned.PayloadSchema
	pinned.MaxAttempts, pinned.TimeoutSecs = versioned.MaxAttempts, versioned.TimeoutSecs
	pinned.RunTimeoutSecs, pinned.RunTTLSecs = versioned.RunTimeoutSecs, versioned.RunTTLSecs
	pinned.ExecutionMode, pinned.Queue = versioned.ExecutionMode, versioned.Queue
	pinned.Tags, pinned.DefaultRunMetadata = versioned.Tags, versioned.DefaultRunMetadata
	return &pinned, nil
}

// replayPayload is the payload of the original, or what it saved at a checkpoint.
func (k *JobKind) replayPayload(ctx context.Context, run Ref, original *domain.JobRun, checkpoint int) (payload, error) {
	if checkpoint == 0 {
		return payload{value: original.Payload, ref: original.PayloadRef}, nil
	}
	saved, err := k.cfg.Store.GetRunCheckpointBySequence(ctx, run.Project, original.ID, checkpoint)
	if err != nil {
		return payload{}, fmt.Errorf("read checkpoint: %w", err)
	}
	return payload{value: saved.State}, nil
}

// outcome is the answer of a move of run to the status to.
func outcome(run Ref, to domain.RunStateName) Outcome {
	return Outcome{
		RunID: run.ID, Kind: run.Kind, TargetID: run.TargetID,
		From: run.Status, To: to, Changed: run.Status != to,
	}
}

// cancelEnded answers the cancel of a run that has ended. A cancel ends a run with the runs below it, so there is
// nothing left below a canceled one unless it was canceled another way.
func (k *JobKind) cancelEnded(ctx context.Context, run Ref) (Outcome, error) {
	if run.Status != domain.RunStateCanceled {
		return Outcome{}, &InvalidStatusError{Status: run.Status, Operation: OperationCancel}
	}
	below, err := k.cfg.Store.CancelDescendantsOfRunsScoped(ctx, run.Project, []string{run.ID}, time.Now(), reasonParentCanceled)
	if err != nil {
		return Outcome{}, fmt.Errorf("cancel runs below a canceled run: %w", err)
	}
	if len(below.JobIDs) > 0 {
		k.cfg.Canceler.ReleaseDependents(ctx, below.JobIDs...)
	}
	out := outcome(run, run.Status)
	out.Below = below.Count
	return out, nil
}

func (k *JobKind) move(ctx context.Context, run Ref, to domain.RunStateName, fields map[string]any) (Outcome, error) {
	if err := k.cfg.Store.UpdateRunStatusScoped(ctx, run.Scope, run.ID, run.Status, to, fields); err != nil {
		return Outcome{}, fmt.Errorf("move job run: %w", err)
	}
	return outcome(run, to), nil
}

// reachedJob returns the job of the run. A caller bound to an environment reaches the jobs of that environment only,
// and the run of a job that moved out of it is ErrRunTargetOutOfReach.
func (k *JobKind) reachedJob(ctx context.Context, run Ref) (*domain.Job, error) {
	job, err := k.cfg.Store.GetJobScoped(ctx, run.Scope, run.TargetID)
	if err == nil {
		return job, nil
	}
	if !errors.Is(err, store.ErrJobNotFound) {
		return nil, fmt.Errorf("get the job of the run: %w", err)
	}
	if _, projectErr := k.cfg.Store.GetJobScoped(ctx, run.Project, run.TargetID); projectErr == nil {
		return nil, ErrRunTargetOutOfReach
	} else if !errors.Is(projectErr, store.ErrJobNotFound) {
		return nil, fmt.Errorf("get the job of the run: %w", projectErr)
	}
	return nil, err
}
