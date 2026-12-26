package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/tidwall/gjson"
	otelattr "go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
)

func (s *Server) handleImmediateTrigger(ctx context.Context, input *TriggerJobInput, state *triggerRequestState) (*TriggerJobOutput, error) {
	job := state.job
	run, err := s.newTriggerRun(newTriggerRunBase(ctx, input, triggerJobRoute, time.Now()), state)
	if err != nil {
		return nil, err
	}
	if run.Asked, err = s.askedFor(ctx, domain.AuditActionJobTriggered, triggerAuditDetails(run)); err != nil {
		return nil, err
	}

	enqueueCtx := ctx
	if state.idempotencyKey == "" {
		// Nothing of the request is written after the run: a key would still have its answer to store.
		enqueueCtx = queue.WithFinalEnqueue(ctx)
	}
	result, err := s.enqueueImmediateTriggerRun(enqueueCtx, state, run)
	if err != nil {
		return nil, err
	}
	if result.keyHolder != nil {
		slog.Info("idempotency conflict resolved",
			fieldJobID, job.ID,
			"idempotency_key_hash", hashIdempotencyKey(state.idempotencyKey),
			"winning_run_id", result.keyHolder.ID)
		return nil, idempotencyResponse(result.keyHolder)
	}
	if result.deduplicatedRun != nil {
		return triggerRunOutput(result.deduplicatedRun, state.payloadHash, false), nil
	}

	markRequestAudited(ctx)
	return triggerRunOutput(run, state.payloadHash, false), nil
}

// triggerRunBase is what every run one request asks for shares.
type triggerRunBase struct {
	metadata  triggerRunMetadata
	createdBy string
	now       time.Time
	// asked is who sent a bulk trigger. A single trigger says more, from the run it built.
	asked json.RawMessage
}

// newTriggerRunBase reads the request once. route names the endpoint in the
// metadata of its runs.
func newTriggerRunBase(ctx context.Context, input *TriggerJobInput, route string, now time.Time) triggerRunBase {
	return triggerRunBase{
		metadata:  newTriggerRunMetadata(ctx, input, route),
		createdBy: actorFromContext(ctx),
		now:       now,
	}
}

// newTriggerRun builds the run one trigger asks for. A single trigger is a bulk
// of one: both build every run here, from the request as the single trigger reads
// it.
func (s *Server) newTriggerRun(base triggerRunBase, state *triggerRequestState) (*domain.JobRun, error) {
	job := state.job
	req := state.req
	scheduledAt, err := triggerScheduledAt(job, state.projectQuota, req.ScheduledAt, base.now)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	metadata := base.metadata.newMap(extractDependencyKey(state.payload))

	run := runs.NewRun(job, runs.Spec{
		Run: domain.JobRun{
			Tags:           req.Tags,
			Payload:        state.payload,
			TriggeredBy:    domain.TriggerManual,
			ScheduledAt:    scheduledAt,
			Priority:       req.Priority,
			ConcurrencyKey: req.ConcurrencyKey,
			IdempotencyKey: state.idempotencyKey,
			VersionNamed:   req.Version != 0,
			CreatedBy:      base.createdBy,
			Asked:          base.asked,
			DebugMode:      req.DebugMode,
			Metadata:       metadata,

			MaxAttemptsOverride:    req.MaxAttempts,
			RunTimeoutSecsOverride: req.RunTimeoutSecs,
			TimeoutSecsOverride:    req.TimeoutSecs,
		},
		JobDefaults: true,
		OwnMetadata: true,
		TTL:         triggerTTL(req),
		DefaultTTL:  s.defaultRunTTL(),
		Now:         base.now,
	})
	state.large.apply(run)
	return run, nil
}

type immediateTriggerResult struct {
	deduplicatedRun *domain.JobRun
	// keyHolder is the run that already holds the request's idempotency key.
	keyHolder *domain.JobRun
}

//nolint:gocognit // Usage admission, idempotency and enqueue stay in one place.
func (s *Server) enqueueImmediateTriggerRun(
	ctx context.Context,
	state *triggerRequestState,
	run *domain.JobRun,
) (*immediateTriggerResult, error) {
	job := state.job
	result := &immediateTriggerResult{}
	initialStatus := run.Status
	if err := s.withTriggerLimitGuard(ctx, job, state.projectQuota, func(guardCtx context.Context, tx store.DBTX) error {
		if job.DedupWindowSecs > 0 {
			existingRun, findErr := s.findRecentDeduplicatedRun(guardCtx, job, state.payload)
			if findErr != nil {
				return fmt.Errorf("evaluate payload deduplication: %w", findErr)
			}
			if existingRun != nil {
				result.deduplicatedRun = existingRun
				return nil
			}
		}
		if initialStatus == domain.RunStateQueued {
			if _, depErr := s.holdForDependencies(guardCtx, run); depErr != nil {
				return depErr
			}
		}
		triggered, err := s.runTriggerer().Trigger(guardCtx, runs.TriggerRequest{
			Run: run,
			Job: job,
			Tx:  tx,
			// A waiting run is stored without the queue, so it is metered here. It is
			// counted once, now: releasing it later does not count it again.
			Admit: s.admitWaitingRun(run),
		})
		if triggered.Existing {
			result.keyHolder = triggered.Run
		}
		return err
	}); err != nil {
		if apiErr := triggerRunsAPIError(err); apiErr != nil {
			return nil, apiErr
		}
		if apiErr := enqueueAPIError(err); apiErr != nil {
			return nil, apiErr
		}
		return nil, s.triggerLimitAPIError(err, "failed to enqueue run")
	}
	return result, nil
}

func (s *Server) admitWaitingRun(run *domain.JobRun) func(context.Context, store.DBTX) error {
	if s.runAdmission == nil {
		return nil
	}
	return func(ctx context.Context, tx store.DBTX) error {
		return s.runAdmission(ctx, tx, []*domain.JobRun{run})
	}
}

// holdForDependencies makes a run that is due now wait while a job dependency
// of it is unmet, and reports whether it did.
func (s *Server) holdForDependencies(ctx context.Context, run *domain.JobRun) (bool, error) {
	gated, err := s.jobHasDependencies(ctx, run.ProjectID, run.JobID)
	if err != nil {
		return false, fmt.Errorf("evaluate job dependencies: %w", err)
	}
	if !gated {
		return false, nil
	}
	return s.holdWhileUnmet(ctx, run)
}

// holdWhileUnmet is holdForDependencies for a run whose job has dependencies.
func (s *Server) holdWhileUnmet(ctx context.Context, run *domain.JobRun) (bool, error) {
	satisfied, err := s.jobDependencyStore().AreJobDependenciesSatisfied(ctx, run)
	if err != nil {
		return false, fmt.Errorf("evaluate job dependencies: %w", err)
	}
	if satisfied {
		return false, nil
	}
	run.Status = domain.RunStateWaiting
	if s.metrics != nil {
		s.metrics.PipelineDependencyWaits.Add(ctx, 1)
	}
	return true, nil
}

// jobHasDependencies reports whether the runs of a job may have to wait. A
// request asks once for all its runs.
func (s *Server) jobHasDependencies(ctx context.Context, projectID, jobID string) (bool, error) {
	scope, err := requestProjectScope(projectID)
	if err != nil {
		s.recordTriggerDependencyGate(ctx, "list_error")
		return false, fmt.Errorf("scope job dependencies: %w", err)
	}
	deps, err := s.listCachedJobDependencies(ctx, scope, jobID, triggerDependencyLimit)
	if err != nil {
		s.recordTriggerDependencyGate(ctx, "list_error")
		return false, fmt.Errorf("list job dependencies: %w", err)
	}
	if len(deps) == 0 {
		s.recordTriggerDependencyGate(ctx, wordSkipped)
		return false, nil
	}
	s.recordTriggerDependencyGate(ctx, "evaluated")
	return true, nil
}

func (s *Server) recordTriggerDependencyGate(ctx context.Context, result string) {
	if s.metrics == nil || s.metrics.TriggerDependencyGate == nil {
		return
	}
	s.metrics.TriggerDependencyGate.Add(ctx, 1, otelmetric.WithAttributes(otelattr.String("result", result)))
}

// triggerAuditDetails is what the entry of a trigger says beside the id and the status of its run.
func triggerAuditDetails(run *domain.JobRun) map[string]any {
	details := map[string]any{fieldPriority: run.Priority, fieldTriggeredBy: run.TriggeredBy}
	if run.ScheduledAt != nil {
		details["scheduled_at"] = run.ScheduledAt
	}
	addKeyHash(details, "idempotency_key_hash", run.IdempotencyKey)
	addTagKeys(details, run.Tags)
	return details
}

// triggeredJob is the answer to a trigger of a job: the run it started, or where the trigger waits when the job gathers
// its triggers.
type triggeredJob struct {
	ID             string              `json:"id,omitempty" doc:"The run. A trigger that waits in a window or in a batch has none yet."`
	Status         domain.RunStateName `json:"status,omitempty" doc:"The status of the run"`
	PayloadHash    string              `json:"payload_hash,omitempty"`
	IdempotencyHit bool                `json:"idempotency_hit" doc:"Whether an earlier trigger with this idempotency key started the run"`
	Debounced      bool                `json:"debounced,omitempty" doc:"The trigger waits in the debounce window of the job"`
	FireAt         *time.Time          `json:"fire_at,omitempty" doc:"When the debounce window ends, if no other trigger comes"`
	Buffered       bool                `json:"buffered,omitempty" doc:"The trigger waits in the batch of the job"`
	Batch          bool                `json:"batch,omitempty" doc:"The trigger filled the batch, and the run has all of it"`
}

func triggerRunOutput(run *domain.JobRun, payloadHash string, idempotencyHit bool) *TriggerJobOutput {
	return &TriggerJobOutput{Body: triggeredJob{
		ID:             run.ID,
		Status:         run.Status,
		PayloadHash:    payloadHash,
		IdempotencyHit: idempotencyHit,
	}}
}

// extractDependencyKey reads the top-level dependency_key string of a payload,
// the first one when the key repeats.
func extractDependencyKey(payload json.RawMessage) string {
	// gjson looks for an object anywhere in the input, so a payload that is not
	// one itself is turned away here.
	body := bytes.TrimLeft(payload, " \t\r\n")
	if len(body) == 0 || body[0] != '{' {
		return ""
	}
	if key := gjson.GetBytes(body, dependencyKeyMetadata); key.Type == gjson.String {
		return key.Str
	}
	return ""
}
