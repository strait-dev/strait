package runs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/google/uuid"
)

// chainKeyPrefix starts the trigger key under which a finished run starts what
// it chains to, so a second report of the same end starts nothing more while the
// key holds.
const chainKeyPrefix = "chain:"

// ChainStore is what starting a chained run reads and writes.
type ChainStore interface {
	TriggerStore
	AdmissionStore
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetProjectQuota(ctx context.Context, scope store.ProjectScope) (*store.ProjectQuota, error)
	GetWorkflowPolicyByProject(ctx context.Context, projectID string) (*domain.WorkflowPolicy, error)
	GetWorkflow(ctx context.Context, id string) (*domain.Workflow, error)
	ListStepsByWorkflowVersion(ctx context.Context, workflowID string, version int) ([]domain.WorkflowStep, error)
}

var _ ChainStore = (*store.Queries)(nil)

// WorkflowStarter starts a workflow run that holds an idempotency key, claimed
// by the transaction that creates the run. A key that already answers with a run
// is a *store.TriggerKeyHeldError.
type WorkflowStarter interface {
	TriggerWorkflowOnce(ctx context.Context, workflowID, projectID string, payload json.RawMessage,
		triggeredBy, idempotencyKey string, extraTags map[string]string) (*domain.WorkflowRun, error)
}

// Chain starts what a finished run chains to. A chained job passes the same job
// check, limits and cost budget as a trigger and is pinned to the job's version
// the same way. A chained workflow passes the project's workflow policy, as a
// triggered one does, and is started by the workflow engine, which applies the
// workflow's own limits.
type Chain struct {
	store      ChainStore
	admission  Admission
	triggerer  *Triggerer
	workflows  WorkflowStarter
	defaultTTL time.Duration
}

// ChainConfig sets what a chain applies besides the limits of the job and its
// project.
type ChainConfig struct {
	// DefaultRunTTL is how long a run of a job without its own may wait for its
	// first start. Zero means the job's timeout and a minute.
	DefaultRunTTL time.Duration
	// DeadLetter refuses chained runs while a dead-letter cap is full.
	DeadLetter DeadLetterLimit
}

// NewChain returns a Chain. A nil workflows starts no workflow.
func NewChain(s ChainStore, q Queue, workflows WorkflowStarter, cfg ChainConfig) *Chain {
	return &Chain{
		store:      s,
		admission:  Admission{Store: s, Queue: q},
		triggerer:  NewTriggerer(s, q, WithDeadLetterLimit(cfg.DeadLetter)),
		workflows:  workflows,
		defaultTTL: cfg.DefaultRunTTL,
	}
}

// Enqueue creates the run of a chained job. run names the job, its project, its
// payload and, as its parent, the run that finished. The rest of run is filled
// from the job.
func (c *Chain) Enqueue(ctx context.Context, run *domain.JobRun) error {
	if run.ParentRunID == "" {
		return errors.New("chain run: the run that finished is not named")
	}
	job, err := c.store.GetJob(ctx, run.JobID)
	if err != nil {
		return chainError("chain run", err)
	}
	if job == nil || job.ProjectID != run.ProjectID {
		return chainError("chain run", ErrJobNotFound)
	}
	if err := CheckJob(job); err != nil {
		return chainError("chain run", err)
	}
	scope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return chainError("chain run", err)
	}
	quota, err := c.store.GetProjectQuota(ctx, scope)
	if err != nil {
		return chainError("chain run", err)
	}
	if err := c.admission.CheckCostBudget(ctx, job.ProjectID, quota); err != nil {
		return chainError("chain run", err)
	}
	c.fillRun(run, job, time.Now())

	err = c.admission.Guard(ctx, job, quota, func(guardCtx context.Context, tx store.DBTX) error {
		result, err := c.triggerer.Trigger(guardCtx, TriggerRequest{Run: run, Job: job, Tx: tx})
		if err == nil && result.Existing {
			run.ID = result.Run.ID
		}
		return err
	})
	if err != nil {
		return chainError("chain run", err)
	}
	return nil
}

// chainError wraps a refusal with domain.ErrChainRefused, so that the caller can
// tell it from a failure worth another attempt. Locks held too long are one.
func chainError(op string, err error) error {
	if errors.Is(err, ErrJobNotFound) || errors.Is(err, ErrInvalidTrigger) || errors.Is(err, ErrLimitReached) {
		return fmt.Errorf("%s: %w: %w", op, domain.ErrChainRefused, err)
	}
	return fmt.Errorf("%s: %w", op, err)
}

func (c *Chain) fillRun(run *domain.JobRun, job *domain.Job, now time.Time) {
	if run.ID == "" {
		run.ID = uuid.Must(uuid.NewV7()).String()
	}
	run.Attempt = 1
	run.Status = domain.RunStateQueued
	run.IdempotencyKey = chainKeyPrefix + run.ParentRunID
	run.JobVersion = job.Version
	run.JobVersionID = job.VersionID
	run.ExecutionMode = job.ExecutionMode
	run.QueueName = job.Queue

	if len(job.Tags) > 0 {
		tags := maps.Clone(job.Tags)
		maps.Copy(tags, run.Tags)
		run.Tags = tags
	}
	if len(job.DefaultRunMetadata) > 0 {
		metadata := maps.Clone(job.DefaultRunMetadata)
		maps.Copy(metadata, run.Metadata)
		run.Metadata = metadata
	}

	ttl := time.Duration(job.TimeoutSecs)*time.Second + time.Minute
	switch {
	case job.RunTTLSecs > 0:
		ttl = time.Duration(job.RunTTLSecs) * time.Second
	case c.defaultTTL > 0:
		ttl = c.defaultTTL
	}
	expiresAt := now.Add(ttl)
	run.ExpiresAt = &expiresAt
}

// TriggerWorkflow starts a chained workflow once per run that finished, which
// extraTags names under domain.ChainTagSourceRun. A repeat starts nothing and returns a
// workflow run with only its ids set. Step overrides are not part of a chain.
func (c *Chain) TriggerWorkflow(
	ctx context.Context,
	workflowID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	_ []domain.StepOverride,
	extraTags map[string]string,
) (*domain.WorkflowRun, error) {
	if c.workflows == nil {
		return nil, errors.New("chain workflow: workflows are not available")
	}
	source := extraTags[domain.ChainTagSourceRun]
	if source == "" {
		return nil, errors.New("chain workflow: the run that finished is not named")
	}
	if err := c.checkWorkflowPolicy(ctx, workflowID, projectID); err != nil {
		return nil, err
	}
	run, err := c.workflows.TriggerWorkflowOnce(ctx, workflowID, projectID, payload, triggeredBy, chainKeyPrefix+source, extraTags)
	var held *store.TriggerKeyHeldError
	if errors.As(err, &held) {
		return &domain.WorkflowRun{ID: held.RunID, WorkflowID: workflowID, ProjectID: projectID}, nil
	}
	if err != nil {
		return nil, chainError("chain workflow", err)
	}
	return run, nil
}

// checkWorkflowPolicy applies the project's workflow policy to the steps of the
// workflow's current version. A project without a policy costs one read.
func (c *Chain) checkWorkflowPolicy(ctx context.Context, workflowID, projectID string) error {
	policy, err := c.store.GetWorkflowPolicyByProject(ctx, projectID)
	if err != nil {
		return fmt.Errorf("chain workflow: load workflow policy: %w", err)
	}
	if policy == nil {
		return nil
	}
	wf, err := c.store.GetWorkflow(ctx, workflowID)
	if err != nil {
		return fmt.Errorf("chain workflow: %w", err)
	}
	steps, err := c.store.ListStepsByWorkflowVersion(ctx, workflowID, wf.Version)
	if err != nil {
		return fmt.Errorf("chain workflow: load workflow steps: %w", err)
	}
	if err := policy.CheckSteps(steps); err != nil {
		return fmt.Errorf("chain workflow: %w: %w", domain.ErrChainRefused, err)
	}
	return nil
}
