package runs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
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
	GetWorkflowPolicyByProjectScoped(ctx context.Context, scope store.ProjectScope) (*domain.WorkflowPolicy, error)
	GetWorkflowScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.Workflow, error)
	ListStepsByWorkflowVersionScoped(ctx context.Context, scope store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error)
}

var _ ChainStore = (*store.Queries)(nil)

// WorkflowStarter starts a workflow run.
type WorkflowStarter interface {
	TriggerWorkflow(ctx context.Context, workflowID, projectID string, payload json.RawMessage,
		triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.WorkflowRun, error)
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
		return fmt.Errorf("chain run: %w", err)
	}
	if job == nil || job.ProjectID != run.ProjectID {
		return fmt.Errorf("chain run: %w", ErrJobNotFound)
	}
	if err := CheckJob(job); err != nil {
		return fmt.Errorf("chain run: %w", err)
	}
	scope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return fmt.Errorf("chain run: %w", err)
	}
	quota, err := c.store.GetProjectQuota(ctx, scope)
	if err != nil {
		return fmt.Errorf("chain run: %w", err)
	}
	if err := c.admission.CheckCostBudget(ctx, job.ProjectID, quota); err != nil {
		return fmt.Errorf("chain run: %w", err)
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
		return fmt.Errorf("chain run: %w", err)
	}
	return nil
}

// TriggerWorkflow starts a chained workflow once per run that finished, which
// extraTags names under domain.ChainTagSourceRun. A repeat starts nothing and returns a
// workflow run with only its ids set. The key claim commits before the engine creates the run, and
// the next start takes over a claim that names no run, so two starts can both reach the engine; the
// unique index on the source run lets only one of them create the run.
func (c *Chain) TriggerWorkflow(
	ctx context.Context,
	workflowID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
) (*domain.WorkflowRun, error) {
	if c.workflows == nil {
		return nil, errors.New("chain workflow: workflows are not available")
	}
	if err := c.checkWorkflowPolicy(ctx, workflowID, projectID); err != nil {
		return nil, err
	}
	txStore, ok := c.store.(triggerTxStore)
	source := extraTags[domain.ChainTagSourceRun]
	if !ok || source == "" {
		return c.workflows.TriggerWorkflow(ctx, workflowID, projectID, payload, triggeredBy, stepOverrides, extraTags)
	}

	key := store.TriggerKey{
		ProjectID:    projectID,
		Kind:         store.TriggerKeyWorkflow,
		DefinitionID: workflowID,
		Key:          chainKeyPrefix + source,
	}
	claim, heldBy, err := claimChainKey(ctx, txStore, key)
	if err != nil {
		return nil, fmt.Errorf("chain workflow: %w", err)
	}
	if heldBy != "" {
		return &domain.WorkflowRun{ID: heldBy, WorkflowID: workflowID, ProjectID: projectID}, nil
	}

	run, err := c.workflows.TriggerWorkflow(ctx, workflowID, projectID, payload, triggeredBy, stepOverrides, extraTags)
	if errors.Is(err, domain.ErrChainAlreadyStarted) {
		// Another start of the same end took over this claim and created the run first, so the
		// database refused this one. The chain has started; the claim is no longer this start's.
		return &domain.WorkflowRun{WorkflowID: workflowID, ProjectID: projectID}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("chain workflow: %w", err)
	}
	if err := txStore.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		return store.SetTriggerKeyRun(txCtx, tx, key, claim, run.ID)
	}); err != nil {
		// The run has started and the key still blocks a second one.
		slog.WarnContext(ctx, "chain workflow: trigger key does not name its run",
			"workflow_run_id", run.ID, "source_run_id", source, "error", err)
	}
	return run, nil
}

// claimChainKey claims key for a new claim id and returns the id, and the holder
// of the key when another start has it. The claim commits before the engine
// starts the run, so that no connection is held while the engine takes its own.
func claimChainKey(ctx context.Context, txStore triggerTxStore, key store.TriggerKey) (claim, heldBy string, err error) {
	claim = uuid.Must(uuid.NewV7()).String()
	err = txStore.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) (err error) {
		heldBy, err = store.ClaimTriggerKey(txCtx, tx, key, claim)
		return err
	})
	return claim, heldBy, err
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

// checkWorkflowPolicy applies the project's workflow policy to the steps of the
// workflow's current version. A project without a policy costs one read.
func (c *Chain) checkWorkflowPolicy(ctx context.Context, workflowID, projectID string) error {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("chain workflow: %w", err)
	}
	policy, err := c.store.GetWorkflowPolicyByProjectScoped(ctx, scope)
	if err != nil {
		return fmt.Errorf("chain workflow: load workflow policy: %w", err)
	}
	if policy == nil {
		return nil
	}
	wf, err := c.store.GetWorkflowScoped(ctx, scope, workflowID)
	if err != nil {
		return fmt.Errorf("chain workflow: %w", err)
	}
	steps, err := c.store.ListStepsByWorkflowVersionScoped(ctx, scope, workflowID, wf.Version)
	if err != nil {
		return fmt.Errorf("chain workflow: load workflow steps: %w", err)
	}
	if err := policy.CheckSteps(steps); err != nil {
		return fmt.Errorf("chain workflow: %w: %w", domain.ErrChainRefused, err)
	}
	return nil
}
