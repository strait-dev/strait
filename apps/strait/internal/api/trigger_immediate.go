package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
	otelattr "go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
)

func (s *Server) handleImmediateTrigger(ctx context.Context, input *TriggerJobInput, state *triggerRequestState) (*TriggerJobOutput, error) {
	job := state.job
	run, err := s.newTriggerRun(ctx, input, state, triggerJobRoute, time.Now())
	if err != nil {
		return nil, err
	}

	result, err := s.enqueueImmediateTriggerRun(ctx, state, run)
	if err != nil {
		return nil, err
	}
	if result.keyHolder != nil {
		slog.Info("idempotency conflict resolved",
			"job_id", job.ID,
			"idempotency_key_hash", hashIdempotencyKey(state.idempotencyKey),
			"winning_run_id", result.keyHolder.ID)
		return nil, idempotencyResponse(result.keyHolder)
	}
	if result.deduplicatedRun != nil {
		return triggerRunOutput(result.deduplicatedRun, state.payloadHash, false), nil
	}

	s.emitImmediateTriggerAudit(ctx, job, run, run.ScheduledAt, state.idempotencyKey, result.waitingRun)
	return triggerRunOutput(run, state.payloadHash, false), nil
}

var (
	dependencyKeyJSONToken     = []byte(`"dependency_key"`)
	jsonUnicodeEscapeIndicator = []byte(`\u`)
)

// newTriggerRun builds the run one trigger asks for. A single trigger is a bulk
// of one: both build every run here, from the request as the single trigger reads
// it. route names the endpoint in the run's metadata.
func (s *Server) newTriggerRun(
	ctx context.Context,
	input *TriggerJobInput,
	state *triggerRequestState,
	route string,
	now time.Time,
) (*domain.JobRun, error) {
	job := state.job
	req := state.req
	scheduledAt, err := triggerScheduledAt(job, state.projectQuota, req.ScheduledAt, now)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	metadata := sentryRunMetadata(ctx, route, nil)
	if dependencyKey := extractDependencyKey(state.payload); dependencyKey != "" {
		metadata[dependencyKeyMetadata] = dependencyKey
	}
	metadata = applyRunTraceHeaderMetadata(metadata, input.Traceparent, input.Tracestate, input.SentryTrace, input.Baggage)

	return runs.NewRun(job, runs.Spec{
		Run: domain.JobRun{
			Tags:           req.Tags,
			Payload:        state.payload,
			TriggeredBy:    domain.TriggerManual,
			ScheduledAt:    scheduledAt,
			Priority:       req.Priority,
			ConcurrencyKey: req.ConcurrencyKey,
			IdempotencyKey: state.idempotencyKey,
			VersionNamed:   req.Version != 0,
			CreatedBy:      actorFromContext(ctx),
			DebugMode:      req.DebugMode,
			Metadata:       metadata,

			MaxAttemptsOverride:    req.MaxAttempts,
			RunTimeoutSecsOverride: req.RunTimeoutSecs,
			TimeoutSecsOverride:    req.TimeoutSecs,
		},
		JobDefaults: true,
		TTL:         triggerTTL(req),
		DefaultTTL:  s.defaultRunTTL(),
		Now:         now,
	}), nil
}

type immediateTriggerResult struct {
	waitingRun      bool
	deduplicatedRun *domain.JobRun
	// keyHolder is the run that already holds the request's idempotency key.
	keyHolder *domain.JobRun
}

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
			held, depErr := s.holdForDependencies(guardCtx, run)
			if depErr != nil {
				return depErr
			}
			result.waitingRun = result.waitingRun || held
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
	satisfied, err := s.triggerDependenciesSatisfied(ctx, run)
	if err != nil {
		return false, fmt.Errorf("evaluate job dependencies: %w", err)
	}
	if satisfied {
		return false, nil
	}
	run.Status = domain.RunStateWaiting
	if s.metrics != nil {
		s.metrics.WorkflowDependencyWaits.Add(ctx, 1)
	}
	return true, nil
}

func (s *Server) triggerDependenciesSatisfied(ctx context.Context, run *domain.JobRun) (bool, error) {
	if s.jobDependencyCache == nil {
		s.recordTriggerDependencyGate(ctx, "uncached")
		return s.store.AreJobDependenciesSatisfied(ctx, run)
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		s.recordTriggerDependencyGate(ctx, "list_error")
		return false, fmt.Errorf("scope job dependencies: %w", err)
	}
	deps, err := s.listCachedJobDependencies(ctx, scope, run.JobID, 1000)
	if err != nil {
		s.recordTriggerDependencyGate(ctx, "list_error")
		return false, fmt.Errorf("list job dependencies: %w", err)
	}
	if len(deps) == 0 {
		s.recordTriggerDependencyGate(ctx, "skipped")
		return true, nil
	}
	s.recordTriggerDependencyGate(ctx, "evaluated")
	return s.store.AreJobDependenciesSatisfied(ctx, run)
}

func (s *Server) recordTriggerDependencyGate(ctx context.Context, result string) {
	if s.metrics == nil || s.metrics.TriggerDependencyGate == nil {
		return
	}
	s.metrics.TriggerDependencyGate.Add(ctx, 1, otelmetric.WithAttributes(otelattr.String("result", result)))
}

func (s *Server) emitImmediateTriggerAudit(
	ctx context.Context,
	job *domain.Job,
	run *domain.JobRun,
	scheduledAt *time.Time,
	idempotencyKey string,
	waitingRun bool,
) {
	if len(run.Tags) == 0 {
		detailsJSON := immediateTriggerAuditDetailsJSON(run, scheduledAt, idempotencyKey, waitingRun)
		if s.emitAuditEventRawAsync(
			auditContextWithProject(ctx, job.ProjectID),
			domain.AuditActionJobTriggered,
			"job",
			job.ID,
			detailsJSON,
		) {
			return
		}
	}
	details := immediateTriggerAuditDetails(run, scheduledAt, idempotencyKey, waitingRun)
	s.emitAuditEventAsync(auditContextWithProject(ctx, job.ProjectID), domain.AuditActionJobTriggered, "job", job.ID, details)
}

type immediateTriggerAuditRecord struct {
	RunID              string `json:"run_id"`
	Priority           int    `json:"priority"`
	TriggeredBy        string `json:"triggered_by"`
	ScheduledAt        string `json:"scheduled_at,omitempty"`
	IdempotencyKeyHash string `json:"idempotency_key_hash,omitempty"`
	Waiting            bool   `json:"waiting,omitempty"`
}

func immediateTriggerAuditDetailsJSON(
	run *domain.JobRun,
	scheduledAt *time.Time,
	idempotencyKey string,
	waitingRun bool,
) json.RawMessage {
	record := immediateTriggerAuditRecord{
		RunID:              run.ID,
		Priority:           run.Priority,
		TriggeredBy:        run.TriggeredBy,
		IdempotencyKeyHash: hashIdempotencyKey(idempotencyKey),
		Waiting:            waitingRun,
	}
	if scheduledAt != nil {
		record.ScheduledAt = scheduledAt.Format(time.RFC3339Nano)
	}
	details, _ := json.Marshal(record) // strings, an int and a bool always marshal
	return details
}

func immediateTriggerAuditDetails(
	run *domain.JobRun,
	scheduledAt *time.Time,
	idempotencyKey string,
	waitingRun bool,
) map[string]any {
	details := map[string]any{
		"run_id":       run.ID,
		"priority":     run.Priority,
		"triggered_by": run.TriggeredBy,
	}
	if scheduledAt != nil {
		details["scheduled_at"] = scheduledAt
	}
	if idempotencyKeyHash := hashIdempotencyKey(idempotencyKey); idempotencyKeyHash != "" {
		details["idempotency_key_hash"] = idempotencyKeyHash
	}
	if keys := tagKeys(run.Tags); len(keys) > 0 {
		details["tag_keys"] = keys
	}
	if waitingRun {
		details["waiting"] = true
	}
	return details
}

type triggerRunResponse struct {
	ID             string              `json:"id"`
	Status         domain.RunStateName `json:"status,omitempty" required:"true"`
	PayloadHash    string              `json:"payload_hash"`
	IdempotencyHit bool                `json:"idempotency_hit"`
}

func triggerRunOutput(run *domain.JobRun, payloadHash string, idempotencyHit bool) *TriggerJobOutput {
	return &TriggerJobOutput{Body: triggerRunResponse{
		ID:             run.ID,
		Status:         run.Status,
		PayloadHash:    payloadHash,
		IdempotencyHit: idempotencyHit,
	}}
}

func extractDependencyKey(payload json.RawMessage) string {
	if len(payload) == 0 {
		return ""
	}
	if bytes.Contains(payload, dependencyKeyJSONToken) {
		if key, ok := extractTopLevelDependencyKey(payload); ok {
			return key
		}
	} else if !bytes.Contains(payload, jsonUnicodeEscapeIndicator) {
		return ""
	}
	var body map[string]any
	if err := json.Unmarshal(payload, &body); err != nil {
		return ""
	}
	if key, ok := body["dependency_key"].(string); ok {
		return key
	}
	return ""
}

func extractTopLevelDependencyKey(payload []byte) (string, bool) {
	depth := 0
	inString := false
	escaped := false
	for i := range payload {
		c := payload[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch c {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			if depth == 1 && bytes.HasPrefix(payload[i:], dependencyKeyJSONToken) {
				if key, ok, definitive := parseDependencyKeyStringValue(payload[i+len(dependencyKeyJSONToken):]); definitive {
					return key, ok
				}
			}
			inString = true
		case '{', '[':
			depth++
		case '}', ']':
			if depth > 0 {
				depth--
			}
		}
	}
	return "", false
}

func parseDependencyKeyStringValue(payload []byte) (string, bool, bool) {
	i := skipJSONWhitespace(payload, 0)
	if i >= len(payload) || payload[i] != ':' {
		return "", false, false
	}
	i = skipJSONWhitespace(payload, i+1)
	if i >= len(payload) || payload[i] != '"' {
		return "", true, true
	}
	start := i
	i++
	escaped := false
	for ; i < len(payload); i++ {
		c := payload[i]
		if escaped {
			escaped = false
			continue
		}
		switch c {
		case '\\':
			escaped = true
		case '"':
			if !bytes.Contains(payload[start:i+1], []byte(`\`)) {
				return string(payload[start+1 : i]), true, true
			}
			value, err := strconv.Unquote(string(payload[start : i+1]))
			if err != nil {
				return "", false, false
			}
			return value, true, true
		}
	}
	return "", false, false
}

func skipJSONWhitespace(payload []byte, i int) int {
	for i < len(payload) {
		switch payload[i] {
		case ' ', '\n', '\r', '\t':
			i++
		default:
			return i
		}
	}
	return i
}
