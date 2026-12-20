package runs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// Operation is something a person does to a run.
type Operation string

// The operations on a run.
const (
	OperationCancel Operation = "cancel"
	OperationPause  Operation = "pause"
	OperationResume Operation = "resume"
	OperationReplay Operation = "replay"
)

var (
	// ErrNotSupportedByKind means runs of this kind can not do what was asked.
	ErrNotSupportedByKind = errors.New("runs of this kind do not support this")
	// ErrInvalidRunStatus means the status of the run does not allow the operation. Read both from
	// *InvalidStatusError.
	ErrInvalidRunStatus = errors.New("the status of the run does not allow this")
	// ErrInvalidReplay means the replay request does not make sense for the run.
	ErrInvalidReplay = errors.New("invalid replay")
	// ErrReasonTooLong means a cancel reason is over MaxReasonLen characters.
	ErrReasonTooLong = fmt.Errorf("the reason is over %d characters", MaxReasonLen)
	// ErrRunTargetOutOfReach means the job of the run is in another environment than the caller acts in.
	ErrRunTargetOutOfReach = errors.New("the run's job is in another environment")
	// ErrReplayTargetMissing means the job of the run is gone.
	ErrReplayTargetMissing = errors.New("the job of the run does not exist")
	// ErrReplayTargetDisabled means the job or the workflow of the run takes no new run.
	ErrReplayTargetDisabled = errors.New("the job or workflow of the run takes no new run")
)

// MaxReasonLen is the most characters of a cancel reason.
const MaxReasonLen = 500

// DefaultCancelReason is the error a canceled run keeps when the request gives none.
const DefaultCancelReason = "canceled by user"

// InvalidStatusError is an ErrInvalidRunStatus with the status the run was found in.
type InvalidStatusError struct {
	Status    domain.RunStateName
	Operation Operation
}

func (e *InvalidStatusError) Error() string {
	return fmt.Sprintf("can not %s a run that is %s", e.Operation, e.Status)
}

// Unwrap lets errors.Is find ErrInvalidRunStatus.
func (e *InvalidStatusError) Unwrap() error { return ErrInvalidRunStatus }

// AlreadyReplayedError refuses the second replay of one dead letter, whatever its kind. It is a
// store.ErrRunAlreadyReplayed.
type AlreadyReplayedError struct {
	// ReplayID is the run that replays it.
	ReplayID string
}

func (e *AlreadyReplayedError) Error() string {
	return "the run was already replayed by run " + e.ReplayID
}

// Unwrap lets errors.Is find store.ErrRunAlreadyReplayed.
func (e *AlreadyReplayedError) Unwrap() error { return store.ErrRunAlreadyReplayed }

// Ref names a run that Controls found in the scope of a request.
type Ref struct {
	ID   string
	Kind domain.RunKind
	// TargetID is the job, the pipeline or the workflow of the run.
	TargetID string
	// Status is the one the run had when it was read. A move is fenced on it or on a later read.
	Status domain.RunStateName
	// Scope is what the caller reaches, and Project the whole project of the run.
	Scope   store.TenantScope
	Project store.ProjectScope
}

// Request is who asks for an operation and why.
type Request struct {
	// Reason is kept as the error of a canceled run. Empty takes DefaultCancelReason.
	Reason string
	// CreatedBy is the actor a new run names.
	CreatedBy string
	// Metadata goes on a new run, such as the trace of the request.
	Metadata map[string]string
}

// ReplayFrom is where a replay starts.
type ReplayFrom string

// The starts of a replay. The zero value is none of them.
const (
	// ReplayFromStart runs everything again.
	ReplayFromStart ReplayFrom = "start"
	// ReplayFromUnfinished keeps the results of the steps that completed.
	ReplayFromUnfinished ReplayFrom = "unfinished"
	// ReplayFromStep is ReplayFromUnfinished that also runs one step, and all that follow it, again.
	ReplayFromStep ReplayFrom = "step"
)

// ReplayRequest is how a run is run again.
type ReplayRequest struct {
	Request

	From ReplayFrom
	// Step is the ref of the step of ReplayFromStep.
	Step string
	// Version is the version of the job to run, zero for the one the run had. Only a job run takes one.
	Version int
	// Checkpoint is the sequence number of the checkpoint whose state is the payload of the new run, zero for
	// the payload of the run. Only a job run takes one.
	Checkpoint int
}

// Validate refuses a request that no run can do.
func (r *ReplayRequest) Validate() error {
	switch r.From {
	case ReplayFromStart, ReplayFromUnfinished:
		if r.Step != "" {
			return fmt.Errorf("%w: a step is named only with from %q", ErrInvalidReplay, ReplayFromStep)
		}
	case ReplayFromStep:
		if r.Step == "" {
			return fmt.Errorf("%w: from %q names a step", ErrInvalidReplay, ReplayFromStep)
		}
	default:
		return fmt.Errorf("%w: from is %q", ErrInvalidReplay, r.From)
	}
	if r.Version < 0 || r.Checkpoint < 0 {
		return fmt.Errorf("%w: a version and a checkpoint are positive", ErrInvalidReplay)
	}
	return nil
}

// Outcome is what a cancel, a pause or a resume did.
type Outcome struct {
	RunID    string
	Kind     domain.RunKind
	TargetID string
	// From and To are the status of the run before and after.
	From, To domain.RunStateName
	// Changed is false when the run was already as asked and nothing was written to it.
	Changed bool
	// PauseRequested says that the run still runs and is paused when its call ends.
	PauseRequested bool
	// Below is the number of runs below it that the cancel ended, as far as the kind counts them. It can be
	// positive with Changed false: a repeated cancel ends what was left.
	Below int64
}

// Replay is the run a replay made.
type Replay struct {
	RunID    string
	Kind     domain.RunKind
	TargetID string
	// OriginalID is the run it replays, and From the status that run ended in.
	OriginalID string
	From       domain.RunStateName
}

// Kind is how the runs of one kind are controlled. JobKind is in this package; pipelines and workflows have the
// others. Every method joins the transaction of ctx when it carries one.
type Kind interface {
	// Cancel ends the run and what is unfinished below it. A canceled run stays as it is, and what is still
	// unfinished below it is canceled. A run that ended another way is an *InvalidStatusError.
	Cancel(ctx context.Context, run Ref, by Request) (Outcome, error)
	// CancelAll cancels the runs, which are unfinished and locked (BulkLocks.LockCancel), in the transaction
	// of ctx.
	CancelAll(ctx context.Context, runs []Ref, by Request) error
	Pause(ctx context.Context, run Ref, by Request) (Outcome, error)
	Resume(ctx context.Context, run Ref, by Request) (Outcome, error)
	// Replay makes a new run linked to run, which has ended and never changes. A dead letter is replayed once, and a
	// repeat is an *AlreadyReplayedError.
	Replay(ctx context.Context, run Ref, req ReplayRequest) (Replay, error)
}

// BulkLocks takes the locks of a bulk request over several kinds before its first run, in the order that
// specs/bulk-kinds proves. Each method runs in the transaction of ctx and holds its locks until that ends.
type BulkLocks interface {
	// LockCancel locks the pipeline runs among the runs together with those whose steps the others execute,
	// and then every other run that the cancel may move, also those of other projects below a workflow run.
	LockCancel(ctx context.Context, project store.ProjectScope, pipelineRunIDs, otherRunIDs []string) error
	// LockReplayRows locks the pipeline runs a replay reads.
	LockReplayRows(ctx context.Context, project store.ProjectScope, pipelineRunIDs []string) error
	// LockReplayLimits locks the run limits of the pipelines that replays of the runs may start.
	LockReplayLimits(ctx context.Context, project store.ProjectScope, pipelineRunIDs []string) error
}

// TreeLocker locks what the cancel of runs may move.
type TreeLocker interface {
	// LockRunTreesToCancel locks, in the transaction of ctx and in the order of every set move
	// (specs/lockorder), the unfinished runs among ids, which are runs of the project, with the unfinished
	// runs below them. Below a workflow run that is every project, as its cancel reaches them all, and below
	// any other run only the project itself.
	LockRunTreesToCancel(ctx context.Context, project store.ProjectScope, ids []string) error
}

// ReplayFinder finds the replay of a dead letter.
type ReplayFinder interface {
	// FirstReplayOf returns the first run that replays the run of the scope, empty when there is none.
	FirstReplayOf(ctx context.Context, scope store.TenantScope, runID string) (string, error)
}

// QuotaReader returns the quotas of a project, nil when it has none.
type QuotaReader func(ctx context.Context, projectID string) (*store.ProjectQuota, error)

// payload is the input of a new run.
type payload struct {
	value json.RawMessage
	ref   *domain.ValueRef
}
