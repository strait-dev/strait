package triggers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/tidwall/gjson"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

const (
	reasonTargetNotFound = "target_not_found"
	reasonProjectClosed  = "project_not_accepting_runs"

	dependencyKeyField = "dependency_key"
)

// Start is one run an event trigger asks for.
type Start struct {
	Scope    store.ProjectScope
	TargetID string
	Payload  json.RawMessage
	// Key is the idempotency key of the run: a second start with it answers the run of the first.
	Key       string
	CreatedBy string
}

// Started is the run of a start.
type Started struct {
	RunID string
	// Existing means an earlier start with the same key created the run.
	Existing bool
}

// Starter starts runs of one kind of target. It works in tx, which ctx has too, and its run commits with the event. A
// *RefusedError, and an error runs.RejectionReason knows, is final for the event; any other is tried again by a repeat.
type Starter interface {
	Start(ctx context.Context, tx store.DBTX, start Start) (Started, error)
}

// StarterFunc is a Starter made of a function.
type StarterFunc func(ctx context.Context, tx store.DBTX, start Start) (Started, error)

// Start implements Starter.
func (f StarterFunc) Start(ctx context.Context, tx store.DBTX, start Start) (Started, error) {
	return f(ctx, tx, start)
}

// JobStore reads the job of a start.
type JobStore interface {
	GetJobScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.Job, error)
	AreJobDependenciesSatisfied(ctx context.Context, run *domain.JobRun) (bool, error)
}

var _ JobStore = (*store.Queries)(nil)

// Jobs starts job runs. Every field but AdmitWaiting and DefaultTTL is required.
type Jobs struct {
	Store     JobStore
	Triggerer *runs.Triggerer
	Admission runs.Admission
	Quotas    runs.QuotaReader
	// AdmitWaiting holds the limits of a run that starts waiting for a job it depends on.
	AdmitWaiting func(ctx context.Context, tx store.DBTX, run *domain.JobRun) error
	// DefaultTTL is the start deadline of a run of a job that sets none.
	DefaultTTL time.Duration
}

var _ Starter = (*Jobs)(nil)

// Start implements Starter.
func (j *Jobs) Start(ctx context.Context, tx store.DBTX, start Start) (Started, error) {
	job, err := j.Store.GetJobScoped(ctx, start.Scope, start.TargetID)
	if errors.Is(err, store.ErrJobNotFound) {
		return Started{}, &RefusedError{Reason: reasonTargetNotFound, Err: err}
	}
	if err != nil {
		return Started{}, fmt.Errorf("read job: %w", err)
	}
	if err := runs.CheckJob(job); err != nil {
		return Started{}, err
	}
	if job.EnvironmentArchived() {
		return Started{}, &RefusedError{Reason: reasonProjectClosed, Err: domain.ErrEnvironmentArchived}
	}
	quota, err := j.Quotas(ctx, job.ProjectID)
	if err != nil {
		return Started{}, fmt.Errorf("read project quota: %w", err)
	}
	if err := j.Admission.CheckCostBudget(ctx, job.ProjectID, quota); err != nil {
		return Started{}, err
	}

	run := j.newRun(ctx, job, start)
	var result runs.TriggerResult
	err = j.Admission.Guard(ctx, job, quota, func(ctx context.Context, guardTx store.DBTX) error {
		// The run commits or rolls back with the event, never on its own.
		if guardTx == nil {
			guardTx = tx
		}
		ready, err := j.Store.AreJobDependenciesSatisfied(ctx, run)
		if err != nil {
			return fmt.Errorf("evaluate job dependencies: %w", err)
		}
		if !ready {
			run.Status = domain.RunStateWaiting
		}
		result, err = j.Triggerer.Trigger(ctx, runs.TriggerRequest{Run: run, Tx: guardTx, Admit: j.admit(run)})
		return err
	})
	if err != nil {
		return Started{}, err
	}
	return Started{RunID: result.Run.ID, Existing: result.Existing}, nil
}

func (j *Jobs) admit(run *domain.JobRun) func(context.Context, store.DBTX) error {
	if j.AdmitWaiting == nil {
		return nil
	}
	return func(ctx context.Context, tx store.DBTX) error { return j.AdmitWaiting(ctx, tx, run) }
}

func (j *Jobs) newRun(ctx context.Context, job *domain.Job, start Start) *domain.JobRun {
	var metadata map[string]string
	if key := dependencyKey(start.Payload); key != "" {
		metadata = map[string]string{dependencyKeyField: key}
	}
	return runs.NewRun(job, runs.Spec{
		Run: domain.JobRun{
			Payload: start.Payload, Metadata: store.WithRunTrace(ctx, metadata),
			TriggeredBy: domain.TriggerEvent, CreatedBy: start.CreatedBy, IdempotencyKey: start.Key,
		},
		JobDefaults: true,
		DefaultTTL:  j.DefaultTTL,
	})
}

// dependencyKey is the top-level dependency_key string of a payload that is an object.
func dependencyKey(payload json.RawMessage) string {
	// gjson finds an object anywhere in its input.
	if body := bytes.TrimLeft(payload, " \t\r\n"); len(body) > 0 && body[0] == '{' {
		if key := gjson.GetBytes(body, dependencyKeyField); key.Type == gjson.String {
			return key.Str
		}
	}
	return ""
}

// PipelineStore reads the pipeline of a start.
type PipelineStore interface {
	GetPipelineScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.Pipeline, error)
}

var _ PipelineStore = (*store.Queries)(nil)

// PipelineEngine creates pipeline runs.
type PipelineEngine interface {
	TriggerPipeline(ctx context.Context, pipelineID, projectID string, payload json.RawMessage, triggeredBy string,
		stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.PipelineRun, error)
}

// Pipelines starts pipeline runs. Both fields are required.
type Pipelines struct {
	Store  PipelineStore
	Engine PipelineEngine
}

var _ Starter = (*Pipelines)(nil)

// Start implements Starter.
func (p *Pipelines) Start(ctx context.Context, tx store.DBTX, start Start) (Started, error) {
	pipeline, err := p.Store.GetPipelineScoped(ctx, start.Scope, start.TargetID)
	if errors.Is(err, store.ErrPipelineNotFound) {
		return Started{}, &RefusedError{Reason: reasonTargetNotFound, Err: err}
	}
	if err != nil {
		return Started{}, fmt.Errorf("read pipeline: %w", err)
	}
	if !pipeline.Enabled {
		return Started{}, &RefusedError{Reason: "pipeline_disabled"}
	}
	key := store.TriggerKey{
		ProjectID: start.Scope.ProjectID(), Kind: store.TriggerKeyPipeline, DefinitionID: start.TargetID, Key: start.Key,
	}
	claim := domain.NewIDString()
	heldBy, err := store.ClaimTriggerKey(ctx, tx, key, claim)
	if err != nil {
		return Started{}, fmt.Errorf("claim the trigger key: %w", err)
	}
	if heldBy != "" {
		return Started{RunID: heldBy, Existing: true}, nil
	}
	run, err := p.Engine.TriggerPipeline(ctx, start.TargetID, start.Scope.ProjectID(), start.Payload, domain.TriggerEvent, nil, nil)
	if err != nil {
		return Started{}, err
	}
	if err := store.SetTriggerKeyRun(ctx, tx, key, claim, run.ID); err != nil {
		return Started{}, fmt.Errorf("keep the trigger key: %w", err)
	}
	return Started{RunID: run.ID}, nil
}
