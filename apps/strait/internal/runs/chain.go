package runs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	GetPipelinePolicyByProjectScoped(ctx context.Context, scope store.ProjectScope) (*domain.PipelinePolicy, error)
	GetPipelineScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.Pipeline, error)
	ListStepsByPipelineVersionScoped(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error)
}

var _ ChainStore = (*store.Queries)(nil)

// PipelineStarter starts a pipeline run.
type PipelineStarter interface {
	TriggerPipeline(ctx context.Context, pipelineID, projectID string, payload json.RawMessage,
		triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.PipelineRun, error)
}

// Chain starts what a finished run chains to. A chained job passes the same job
// check, limits and cost budget as a trigger and is pinned to the job's version
// the same way. A chained pipeline passes the project's pipeline policy, as a
// triggered one does, and is started by the pipeline engine, which applies the
// pipeline's own limits.
type Chain struct {
	store      ChainStore
	admission  Admission
	triggerer  *Triggerer
	pipelines  PipelineStarter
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

// NewChain returns a Chain. A nil pipelines starts no pipeline.
func NewChain(s ChainStore, q Queue, pipelines PipelineStarter, cfg ChainConfig) *Chain {
	return &Chain{
		store:      s,
		admission:  Admission{Store: s, Queue: q},
		triggerer:  NewTriggerer(s, q, WithDeadLetterLimit(cfg.DeadLetter)),
		pipelines:  pipelines,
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
	run.IdempotencyKey = chainKeyPrefix + run.ParentRunID
	*run = *NewRun(job, Spec{Run: *run, JobDefaults: true, DefaultTTL: c.defaultTTL})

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

// TriggerPipeline starts a chained pipeline once per run that finished, which
// extraTags names under domain.ChainTagSourceRun. A repeat starts nothing and returns a
// pipeline run with only its ids set. The key claim commits before the engine creates the run, and
// the next start takes over a claim that names no run, so two starts can both reach the engine; the
// unique index on the source run lets only one of them create the run.
func (c *Chain) TriggerPipeline(
	ctx context.Context,
	pipelineID, projectID string,
	payload json.RawMessage,
	triggeredBy string,
	stepOverrides []domain.StepOverride,
	extraTags map[string]string,
) (*domain.PipelineRun, error) {
	if c.pipelines == nil {
		return nil, errors.New("chain pipeline: pipelines are not available")
	}
	if err := c.checkPipelinePolicy(ctx, pipelineID, projectID); err != nil {
		return nil, err
	}
	txStore, ok := c.store.(triggerTxStore)
	source := extraTags[domain.ChainTagSourceRun]
	if !ok || source == "" {
		return c.pipelines.TriggerPipeline(ctx, pipelineID, projectID, payload, triggeredBy, stepOverrides, extraTags)
	}

	key := store.TriggerKey{
		ProjectID:    projectID,
		Kind:         store.TriggerKeyPipeline,
		DefinitionID: pipelineID,
		Key:          chainKeyPrefix + source,
	}
	claim, heldBy, err := claimChainKey(ctx, txStore, key)
	if err != nil {
		return nil, fmt.Errorf("chain pipeline: %w", err)
	}
	if heldBy != "" {
		return &domain.PipelineRun{ID: heldBy, PipelineID: pipelineID, ProjectID: projectID}, nil
	}

	run, err := c.pipelines.TriggerPipeline(ctx, pipelineID, projectID, payload, triggeredBy, stepOverrides, extraTags)
	if errors.Is(err, domain.ErrChainAlreadyStarted) {
		// Another start of the same end took over this claim and created the run first, so the
		// database refused this one. The chain has started; the claim is no longer this start's.
		return &domain.PipelineRun{PipelineID: pipelineID, ProjectID: projectID}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("chain pipeline: %w", err)
	}
	if err := txStore.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		return store.SetTriggerKeyRun(txCtx, tx, key, claim, run.ID)
	}); err != nil {
		// The run has started and the key still blocks a second one.
		slog.WarnContext(ctx, "chain pipeline: trigger key does not name its run",
			"pipeline_run_id", run.ID, "source_run_id", source, "error", err)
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

// checkPipelinePolicy applies the project's pipeline policy to the steps of the
// pipeline's current version. A project without a policy costs one read.
func (c *Chain) checkPipelinePolicy(ctx context.Context, pipelineID, projectID string) error {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("chain pipeline: %w", err)
	}
	policy, err := c.store.GetPipelinePolicyByProjectScoped(ctx, scope)
	if err != nil {
		return fmt.Errorf("chain pipeline: load pipeline policy: %w", err)
	}
	if policy == nil {
		return nil
	}
	wf, err := c.store.GetPipelineScoped(ctx, scope, pipelineID)
	if err != nil {
		return fmt.Errorf("chain pipeline: %w", err)
	}
	steps, err := c.store.ListStepsByPipelineVersionScoped(ctx, scope, pipelineID, wf.Version)
	if err != nil {
		return fmt.Errorf("chain pipeline: load pipeline steps: %w", err)
	}
	if err := policy.CheckSteps(steps); err != nil {
		return fmt.Errorf("chain pipeline: %w: %w", domain.ErrChainRefused, err)
	}
	return nil
}
