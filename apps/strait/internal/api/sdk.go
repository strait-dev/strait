package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"

	"strait/internal/access"
	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

type contextKey string

const (
	ctxRunIDKey           contextKey = "run_id"
	ctxRunAttemptKey      contextKey = "run_attempt"
	ctxRunClaimKey        contextKey = "run_claim"
	ctxSDKVersionKey      contextKey = "sdk_version"
	ctxSDKCapabilitiesKey contextKey = "sdk_capabilities"
)

type SDKCapabilities struct {
	Progress   bool
	Checkpoint bool
}

type runTokenClaims = straitcrypto.RunTokenClaims

type runTokenStateGetter interface {
	GetRunTokenState(ctx context.Context, id string) (store.RunTokenState, error)
}

// runClaimSuperseded reports whether the run has moved past the attempt or the
// claim a token was minted for.
func runClaimSuperseded(run store.RunTokenState, attempt int, claim int64) bool {
	return run.Attempt != attempt || !domain.RunClaimHeld(run.State, run.ClaimGeneration, claim)
}

const staleRunClaimMessage = "run token claim is stale: the run has moved on"

// errRunTokenStateUnsupported is returned when the configured store does not
// implement runTokenStateGetter. Production stores always do; this sentinel
// surfaces a misconfigured test fake so runTokenAuth can fail closed (401)
// rather than fall back to attempt=0 and silently bypass the staleness check.
var errRunTokenStateUnsupported = errors.New("store does not support run token state lookup")

// activeRunMutationStore is the fenced half of the store: every SDK call holds the project, the
// attempt and the claim of the run its token names. APIStore embeds it, so an SDK handler has no
// unfenced call to fall back to.
type activeRunMutationStore interface {
	EnsureRunActiveForAttempt(ctx context.Context, scope store.ProjectScope, id string, attempt int) error
	InsertEventForActiveRun(ctx context.Context, scope store.ProjectScope, event *domain.RunEvent, attempt int) error
	UpdateRunMetadataForActiveRun(ctx context.Context, scope store.ProjectScope, id string, annotations map[string]string, attempt int) error
	UpdateHeartbeatForActiveRun(ctx context.Context, scope store.ProjectScope, id string, attempt int) error
	CreateRunCheckpointForActiveRun(ctx context.Context, scope store.ProjectScope, checkpoint *domain.RunCheckpoint, attempt int) error
	UpsertRunStateForActiveRun(ctx context.Context, scope store.ProjectScope, s *domain.RunState, attempt int) error
	GetRunStateForActiveRun(ctx context.Context, scope store.ProjectScope, runID string, key string, attempt int) (*domain.RunState, error)
	ListRunStateForActiveRun(ctx context.Context, scope store.ProjectScope, runID string, attempt int) ([]domain.RunState, error)
	DeleteRunStateForActiveRun(ctx context.Context, scope store.ProjectScope, runID string, key string, attempt int) error
	UpsertRunOutputForActiveRun(ctx context.Context, scope store.ProjectScope, output *domain.RunOutput, attempt int) error
	UpsertJobMemoryWithQuotaForActiveRun(ctx context.Context, scope store.ProjectScope, runID string, mem *domain.JobMemory, maxPerKey int, maxPerJob int, attempt int) error
	GetJobMemoryForActiveRun(ctx context.Context, scope store.ProjectScope, runID string, jobID string, key string, attempt int) (*domain.JobMemory, error)
	ListJobMemoryForActiveRun(ctx context.Context, scope store.ProjectScope, runID string, jobID string, attempt int) ([]domain.JobMemory, error)
	DeleteJobMemoryForActiveRun(ctx context.Context, scope store.ProjectScope, runID string, jobID string, key string, attempt int) error
	IsActiveRunInDebugMode(ctx context.Context, scope store.ProjectScope, runID string, attempt int) (bool, error)
	CreateRunResourceSnapshotForActiveRun(ctx context.Context, scope store.ProjectScope, snapshot *domain.RunResourceSnapshot, attempt int) error
	UpdateRunStatusForActiveRunScoped(ctx context.Context, scope store.ProjectScope, id string, from domain.RunStateName, to domain.RunStateName, fields map[string]any, attempt int) error
}

var _ activeRunMutationStore = (*store.Queries)(nil)

// runTokenScope is the project of the token's run, which runTokenAuth put on the context. With no
// project it is the zero scope, which every store call refuses.
func runTokenScope(ctx context.Context) store.ProjectScope {
	scope, _ := store.NewProjectScope(projectIDFromContext(ctx))
	return scope
}

func runTokenAttemptFromContext(ctx context.Context) int {
	attempt, _ := ctx.Value(ctxRunAttemptKey).(int)
	return attempt
}

func runTokenClaimFromContext(ctx context.Context) int64 {
	claim, _ := ctx.Value(ctxRunClaimKey).(int64)
	return claim
}

func (s *Server) guardedSDKMutationError(ctx context.Context, err error) error {
	if answered, ok := errors.AsType[huma.StatusError](err); ok {
		return answered
	}
	if errors.Is(err, store.ErrRunConflict) {
		if revalidateErr := s.revalidateRunTokenState(ctx); revalidateErr != nil {
			return revalidateErr
		}
		return huma.Error409Conflict("run is not active for this SDK token")
	}
	if errors.Is(err, store.ErrRunNotFound) {
		return huma.Error404NotFound("run not found")
	}
	// A waiting run cannot complete or fail until it runs again.
	if _, ok := errors.AsType[*domain.InvalidTransitionError](err); ok {
		return huma.Error409Conflict("run status conflict")
	}
	return nil
}

func (s *Server) ensureSDKRunActive(ctx context.Context, runID string) error {
	if err := s.sdkStore().EnsureRunActiveForAttempt(ctx, runTokenScope(ctx), runID, runTokenAttemptFromContext(ctx)); err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return sdkErr
		}
		return internalError("failed to verify run status", err)
	}
	return nil
}

func sdkVersionFromContext(ctx context.Context) string {
	v, _ := ctx.Value(ctxSDKVersionKey).(string)
	return v
}

func sdkCapabilitiesFromContext(ctx context.Context) SDKCapabilities {
	v, ok := ctx.Value(ctxSDKCapabilitiesKey).(SDKCapabilities)
	if !ok {
		return SDKCapabilities{}
	}
	return v
}

func sdkCapabilitiesHeader(c SDKCapabilities) string {
	switch {
	case c.Progress && c.Checkpoint:
		return "progress,checkpoint"
	case c.Progress:
		return "progress"
	case c.Checkpoint:
		return "checkpoint"
	default:
		return "none"
	}
}

func resolveSDKCapabilities(version string) SDKCapabilities {
	version = strings.TrimSpace(version)
	if version == "" {
		return SDKCapabilities{}
	}
	if len(version) == 1 {
		return sdkCapabilitiesForOneDigitMajor(version[0])
	}
	if version[1] == '.' {
		return sdkCapabilitiesForOneDigitMajor(version[0])
	}
	majorRaw := version
	if idx := strings.IndexByte(majorRaw, '.'); idx >= 0 {
		majorRaw = majorRaw[:idx]
	}
	major, err := strconv.Atoi(majorRaw)
	if err != nil || major < 2 {
		return SDKCapabilities{}
	}
	return SDKCapabilities{Progress: true, Checkpoint: true}
}

func sdkCapabilitiesForOneDigitMajor(major byte) SDKCapabilities {
	if major >= '2' && major <= '9' {
		return SDKCapabilities{Progress: true, Checkpoint: true}
	}
	return SDKCapabilities{}
}

func applySDKResponseHeaders(ctx context.Context, w http.ResponseWriter) {
	version := sdkVersionFromContext(ctx)
	if version == "" {
		version = "legacy"
	}
	w.Header().Set("X-Sdk-Version-Accepted", version)
	w.Header().Set("X-Sdk-Capabilities", sdkCapabilitiesHeader(sdkCapabilitiesFromContext(ctx)))
}

func (s *Server) sdkResponseHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		applySDKResponseHeaders(r.Context(), w)
		next.ServeHTTP(w, r)
	})
}

func (s *Server) runTokenAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, ok := s.runTokenClaims(w, r)
		if !ok {
			return
		}
		projectID, ok := s.admitRunToken(w, r, claims)
		if !ok {
			return
		}
		recordAuthDecision(r.Context(), fieldJWT, fieldSuccess)
		if claims.IssuedAt != nil {
			recordAuthTokenAge(r.Context(), fieldJWT, claims.IssuedAt.Time)
		}
		ctx := withRunTokenIdentity(r.Context(), r, claims, projectID)
		s.serveAuthenticated(next, w, r.WithContext(ctx))
	})
}

func refuseRunToken(w http.ResponseWriter, r *http.Request, status int, message string) {
	recordAuthDecision(r.Context(), fieldJWT, fieldFailure)
	respondError(w, r, status, message)
}

// runTokenClaims reads and checks the token itself. It is the only parse of the
// token in a request: the claims it returns are what the rest of the request
// reads. It answers the request when the token is refused.
func (s *Server) runTokenClaims(w http.ResponseWriter, r *http.Request) (*straitcrypto.RunTokenClaims, bool) {
	auth := r.Header.Get("Authorization")
	if auth == "" || !strings.HasPrefix(auth, "Bearer ") {
		refuseRunToken(w, r, http.StatusUnauthorized, "missing or invalid authorization header")
		return nil, false
	}
	// The issuer binding keeps a token issued for another audience, such as
	// an SSE token, off the SDK plane.
	claims, err := straitcrypto.ParseRunToken(s.config.JWTSigningKey, strings.TrimPrefix(auth, "Bearer "), s.authNow)
	if err != nil {
		refuseRunToken(w, r, http.StatusUnauthorized, "invalid run token")
		return nil, false
	}
	subject := claims.Subject
	if subject == "" {
		refuseRunToken(w, r, http.StatusUnauthorized, "missing run ID in token")
		return nil, false
	}
	if claims.Attempt <= 0 {
		refuseRunToken(w, r, http.StatusUnauthorized, "missing run attempt in token")
		return nil, false
	}
	if claims.Claim <= 0 {
		refuseRunToken(w, r, http.StatusUnauthorized, "missing run claim in token")
		return nil, false
	}
	// This runs before requireUUIDPath, and must compare the same id the
	// handler gets from it.
	urlRunID := chi.URLParam(r, pathParamRunID)
	if s.txPool != nil {
		if id, ok := canonicalPathID(r, pathParamRunID, urlRunID); ok {
			urlRunID = id
		}
	}
	if urlRunID != "" && subject != urlRunID {
		refuseRunToken(w, r, http.StatusForbidden, "token does not match run ID")
		return nil, false
	}
	return claims, true
}

// admitRunToken checks the token against the run as it stands and returns the
// run's project. It answers the request when the token is refused.
func (s *Server) admitRunToken(w http.ResponseWriter, r *http.Request, claims *straitcrypto.RunTokenClaims) (string, bool) {
	subject := claims.Subject
	issuerPresent := claims.Issuer != ""
	// Reject run tokens for runs that have already reached a terminal
	// state. The token's exp typically outlives the run, so without this
	// guard a stolen token could keep writing logs/state/memory long
	// after the runtime is gone. We use the lightweight GetRunStatus
	// (single indexed lookup) so this stays cheap on hot SDK paths like
	// heartbeat. Read-only post-mortem fetches must use the regular API
	// key plane, not the run-token plane.
	// The token names a run, not a project: the run says which project it is.
	current, statusErr := s.getRunTokenState(store.PlatformContext(r.Context(), store.PlatformCredential), subject)
	projectID := current.ProjectID
	if statusErr != nil {
		if errors.Is(statusErr, store.ErrRunNotFound) {
			refuseRunToken(w, r, http.StatusNotFound, "run not found")
			return "", false
		}
		if errors.Is(statusErr, errRunTokenStateUnsupported) {
			refuseRunToken(w, r, http.StatusUnauthorized, "run token state lookup unavailable")
			return "", false
		}
		recordAuthDecision(r.Context(), fieldJWT, fieldFailure)
		respondServerError(w, r, "failed to verify run status", statusErr)
		return "", false
	}
	if current.State.IsFinal() {
		recordAuthDecision(r.Context(), fieldJWT, fieldFailure)
		s.emitRunTokenRejectedAudit(r.Context(), subject, projectID, "terminal_run", issuerPresent)
		respondError(w, r, http.StatusGone, "run has reached a terminal state")
		return "", false
	}
	if runClaimSuperseded(current, claims.Attempt, claims.Claim) {
		recordAuthDecision(r.Context(), fieldJWT, fieldFailure)
		s.emitRunTokenRejectedAudit(r.Context(), subject, projectID, "stale_claim", issuerPresent)
		respondError(w, r, http.StatusConflict, staleRunClaimMessage)
		return "", false
	}
	if reason, ok := workflowRunTokenScope(r, current.Kind, claims.Workflow); !ok {
		recordAuthDecision(r.Context(), fieldJWT, fieldFailure)
		s.emitRunTokenRejectedAudit(r.Context(), subject, projectID, reason, issuerPresent)
		respondError(w, r, http.StatusForbidden, workflowRunTokenScopeMessage)
		return "", false
	}
	if claims.AssignmentID != "" {
		if err := s.verifyRunTokenAssignment(store.ProjectScopedContext(r.Context(), projectID), subject, projectID, claims.AssignmentID); err != nil {
			recordAuthDecision(r.Context(), fieldJWT, fieldFailure)
			s.emitRunTokenRejectedAudit(r.Context(), subject, projectID, "assignment_mismatch", issuerPresent)
			respondError(w, r, http.StatusUnauthorized, err.Error())
			return "", false
		}
	}
	return projectID, true
}

const workflowRunTokenScopeMessage = "this route is not open to the token of a workflow call or to a workflow run"

// workflowRunTokenScope keeps workflow runs and the tokens of workflow calls to the routes of the workflow
// protocol. A call token is signed with the key and issuer of a job's run token, and every other route under
// /sdk/v1/runs/{runID} acts on a run as on a job: it would end, extend or charge the run past the engine,
// which ends a call, saves its journal and charges its compute. Only the values a call stores and reads are
// open (protocol.md section 1; the steps routes check a call token themselves). The token of a job is
// refused on a workflow run, and a call token on a run of another kind. It returns the reason for the audit
// event of a refusal.
func workflowRunTokenScope(r *http.Request, kind domain.RunKind, workflowToken bool) (string, bool) {
	workflowRun := kind == domain.RunKindWorkflow
	switch {
	case !workflowRun && !workflowToken:
		return "", true
	case !workflowToken:
		return "job_token_on_workflow_run", false
	case !workflowRun:
		return "workflow_token_on_other_run", false
	case workflowCallRoute(r):
		return "", true
	default:
		return "workflow_token_route", false
	}
}

// workflowCallRoute reports whether r is one of the routes a workflow call uses: POST /values and
// GET /values/{valueID}. It reads the path left to the router of /sdk/v1/runs/{runID}, so an unknown or
// missing path is refused.
func workflowCallRoute(r *http.Request) bool {
	rctx := chi.RouteContext(r.Context())
	if rctx == nil {
		return false
	}
	switch rest := rctx.RoutePath; r.Method {
	case http.MethodPost:
		return rest == "/values"
	case http.MethodGet:
		id, ok := strings.CutPrefix(rest, "/values/")
		return ok && id != "" && !strings.Contains(id, "/")
	default:
		return false
	}
}

// withRunTokenIdentity puts the run the token names, and its claim, on the
// request's context.
func withRunTokenIdentity(ctx context.Context, r *http.Request, claims *straitcrypto.RunTokenClaims, projectID string) context.Context {
	subject := claims.Subject
	sdkVersion := strings.TrimSpace(r.Header.Get("X-Sdk-Version"))
	sdkCaps := resolveSDKCapabilities(sdkVersion)
	ctx = context.WithValue(ctx, ctxRunIDKey, subject)
	ctx = context.WithValue(ctx, ctxRunAttemptKey, claims.Attempt)
	ctx = context.WithValue(ctx, ctxRunClaimKey, claims.Claim)
	// The store checks the claim again in the statement that writes, which
	// is what orders a write against a reclaim.
	ctx = store.WithRunClaim(ctx, subject, claims.Claim)
	ctx = context.WithValue(ctx, ctxSDKVersionKey, sdkVersion)
	ctx = context.WithValue(ctx, ctxSDKCapabilitiesKey, sdkCaps)
	return withActor(ctx, access.Actor{Kind: access.KindRunToken, ID: "run:" + subject, ProjectID: projectID})
}

func (s *Server) emitRunTokenRejectedAudit(ctx context.Context, runID, projectID, reason string, issuerPresent bool) {
	if projectID == "" {
		return
	}
	ctx = context.WithValue(ctx, ctxProjectIDKey, projectID)
	s.emitAuditEventAsync(ctx, domain.AuditActionAuthRunTokenRejected, "run", runID, map[string]any{
		fieldReason:      reason,
		fieldRunID:       runID,
		"issuer_present": issuerPresent,
	})
}

func (s *Server) revalidateRunTokenState(ctx context.Context) error {
	runID, _ := ctx.Value(ctxRunIDKey).(string)
	return s.revalidateRun(ctx, runID)
}

// revalidateRun checks the live state of runID for the request in ctx.
func (s *Server) revalidateRun(ctx context.Context, runID string) error {
	if runID == "" {
		// Run-token routes always carry the run id from runTokenAuth. Without one
		// there is nothing to check the request against, so it is refused.
		return huma.Error401Unauthorized("missing run identity")
	}
	current, err := s.getRunTokenState(ctx, runID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return huma.Error404NotFound("run not found")
		}
		if errors.Is(err, errRunTokenStateUnsupported) {
			return huma.Error401Unauthorized("run token state lookup unavailable")
		}
		return internalError("failed to verify run status", err)
	}
	if current.State.IsFinal() {
		return huma.Error410Gone("run has reached a terminal state")
	}
	claim := runTokenClaimFromContext(ctx)
	if claim > 0 && runClaimSuperseded(current, runTokenAttemptFromContext(ctx), claim) {
		return huma.Error409Conflict(staleRunClaimMessage)
	}
	return nil
}

func (s *Server) getRunTokenState(ctx context.Context, runID string) (store.RunTokenState, error) {
	if getter, ok := s.store.(runTokenStateGetter); ok {
		return getter.GetRunTokenState(ctx, runID)
	}
	return store.RunTokenState{}, errRunTokenStateUnsupported
}

func (s *Server) verifyRunTokenAssignment(ctx context.Context, runID, projectID, assignmentID string) error {
	getter, ok := s.store.(interface {
		GetWorkerTask(ctx context.Context, taskID string) (*domain.WorkerTask, error)
	})
	if !ok {
		return errors.New("failed to verify run assignment")
	}
	task, err := getter.GetWorkerTask(ctx, assignmentID)
	if err != nil {
		return errors.New("run assignment not found")
	}
	if task == nil {
		return errors.New("run assignment not found")
	}
	if task.RunID != runID || task.ProjectID != projectID {
		return errors.New("run token assignment mismatch")
	}
	if !isActiveWorkerTaskAssignmentStatus(task.Status) {
		return errors.New("run assignment is no longer active")
	}
	return nil
}

func isActiveWorkerTaskAssignmentStatus(status domain.WorkerTaskStatus) bool {
	switch status {
	case domain.WorkerTaskStatusAssigned, domain.WorkerTaskStatusAccepted:
		return true
	default:
		return false
	}
}

type SDKRunIDInput struct {
	RunID string `path:"runID"`
}

type SDKGetPayloadOutput struct{ Body any }

func (s *Server) handleSDKGetPayload(ctx context.Context, input *SDKRunIDInput) (*SDKGetPayloadOutput, error) {
	run, err := s.tenantRun(ctx, input.RunID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to get run", err)
	}
	if run.PayloadRef != nil {
		data, err := s.values.Load(ctx, store.RunValueOwner(run.ProjectID, run.ID), *run.PayloadRef)
		if err != nil {
			return nil, valueAPIError(err, "failed to read payload")
		}
		document, err := valueDocument(data)
		if err != nil {
			return nil, err
		}
		return &SDKGetPayloadOutput{Body: document}, nil
	}
	if len(run.Payload) == 0 {
		return &SDKGetPayloadOutput{Body: nil}, nil
	}
	// The stored JSON goes out as it is: a decoded number would lose the digits a float64 cannot hold.
	if !json.Valid(run.Payload) {
		return nil, internalError("failed to parse payload", fmt.Errorf("the payload of run %s is not JSON", run.ID))
	}
	return &SDKGetPayloadOutput{Body: run.Payload}, nil
}

type SDKLogRequest struct {
	Type    string          `json:"type,omitempty"`
	Level   string          `json:"level,omitempty"`
	Message string          `json:"message" validate:"required"`
	Data    json.RawMessage `json:"data,omitempty"`
}
type SDKLogInput struct {
	RunID string `path:"runID"`
	Body  SDKLogRequest
}
type SDKLogOutput struct{ Body *domain.RunEvent }

func (s *Server) handleSDKLog(ctx context.Context, input *SDKLogInput) (*SDKLogOutput, error) {
	runID := input.RunID
	req := input.Body
	event := sdkLogEvent(runID, req)
	err := s.sdkStore().InsertEventForActiveRun(ctx, runTokenScope(ctx), event, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to insert event", fmt.Errorf("run %s: %w", runID, err))
	}
	s.publishSDKLogEvents(ctx, runID, []*domain.RunEvent{event})
	return &SDKLogOutput{Body: event}, nil
}

type SDKProgressRequest struct {
	Percent    float64 `json:"percent" validate:"min=0,max=100"`
	Message    string  `json:"message" validate:"required"`
	Step       string  `json:"step,omitempty"`
	ETASeconds int     `json:"eta_seconds,omitempty"`
}
type SDKProgressInput struct {
	RunID string `path:"runID"`
	Body  SDKProgressRequest
}
type SDKProgressOutput struct{ Body *domain.RunEvent }

func (s *Server) handleSDKProgress(ctx context.Context, input *SDKProgressInput) (*SDKProgressOutput, error) {
	runID := input.RunID
	req := input.Body
	data, err := marshalSDKProgressData(req.Percent, req.Step, req.ETASeconds)
	if err != nil {
		return nil, internalError("failed to marshal progress payload", err)
	}
	event := &domain.RunEvent{RunID: runID, Type: domain.EventProgress, Level: wordInfo, Message: req.Message, Data: data}
	eventErr := s.sdkStore().InsertEventForActiveRun(ctx, runTokenScope(ctx), event, runTokenAttemptFromContext(ctx))
	if eventErr != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, eventErr); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to insert event", fmt.Errorf("run %s: %w", runID, eventErr))
	}
	if s.pubsub != nil {
		payload, err := marshalSDKProgressEventPayload(runID, req.Message, req.Percent, req.Step, req.ETASeconds, time.Now().UTC())
		if err != nil {
			slog.Warn("failed to marshal progress payload", fieldRunID, runID, fieldError, err)
		} else {
			if err := s.pubsub.Publish(ctx, apiRunPubSubChannel(runID), payload); err != nil {
				slog.Warn("failed to publish progress event", fieldRunID, runID, fieldError, err)
			}
		}
	}
	return &SDKProgressOutput{Body: event}, nil
}

type SDKAnnotateRequest struct {
	Annotations map[string]string `json:"annotations" validate:"required,min=1"`
}
type SDKAnnotateInput struct {
	RunID string `path:"runID"`
	Body  SDKAnnotateRequest
}
type SDKAnnotateOutput struct{ Body *domain.JobRun }

const (
	maxRunAnnotations   = 50
	maxAnnotationKeyLen = 128
)

func (s *Server) handleSDKAnnotate(ctx context.Context, input *SDKAnnotateInput) (*SDKAnnotateOutput, error) {
	runID := input.RunID
	req := input.Body
	if len(req.Annotations) > maxRunAnnotations {
		return nil, huma.Error400BadRequest("too many annotations (max 50)")
	}
	for key, value := range req.Annotations {
		if strings.TrimSpace(key) == "" {
			return nil, huma.Error400BadRequest("annotation keys must be non-empty")
		}
		if len(key) > maxAnnotationKeyLen {
			return nil, huma.Error400BadRequest("annotation key too long (max 128 characters)")
		}
		if len(value) > 1024 {
			return nil, huma.Error400BadRequest("annotation value too long (max 1024 characters)")
		}
	}
	err := s.sdkStore().UpdateRunMetadataForActiveRun(ctx, runTokenScope(ctx), runID, req.Annotations, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to update run annotations", err)
	}
	updatedRun, err := s.tenantRun(ctx, runID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to fetch run", err)
	}
	return &SDKAnnotateOutput{Body: updatedRun}, nil
}

type SDKHeartbeatOutput struct{ Body map[string]string }

func (s *Server) handleSDKHeartbeat(ctx context.Context, input *SDKRunIDInput) (*SDKHeartbeatOutput, error) {
	err := s.sdkStore().UpdateHeartbeatForActiveRun(ctx, runTokenScope(ctx), input.RunID, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to update heartbeat", fmt.Errorf("run %s: %w", input.RunID, err))
	}
	return &SDKHeartbeatOutput{Body: map[string]string{fieldStatus: "ok"}}, nil
}

type SDKCheckpointRequest struct {
	Source string          `json:"source,omitempty"`
	State  json.RawMessage `json:"state" validate:"required"`
}
type SDKCheckpointInput struct {
	RunID string `path:"runID"`
	Body  SDKCheckpointRequest
}
type SDKCheckpointOutput struct{ Body *domain.RunCheckpoint }

func (s *Server) handleSDKCheckpoint(ctx context.Context, input *SDKCheckpointInput) (*SDKCheckpointOutput, error) {
	runID := input.RunID
	req := input.Body
	source := strings.TrimSpace(req.Source)
	if source == "" {
		source = "sdk"
	}
	checkpoint := &domain.RunCheckpoint{ID: domain.NewIDString(), RunID: runID, Source: source, State: req.State}
	if err := s.sdkStore().CreateRunCheckpointForActiveRun(ctx, runTokenScope(ctx), checkpoint, runTokenAttemptFromContext(ctx)); err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to create checkpoint", err)
	}
	return &SDKCheckpointOutput{Body: checkpoint}, nil
}
