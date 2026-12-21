package rest

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// Code-first workflows: registration by a deploy, and the trigger of a run. The routes answer 503
// on a server built without the workflows service.

const (
	tagWorkflows = "Workflows"
	// workflowRegisterRateLimit is the registrations of one client in a minute. Every instance of
	// a build registers as it starts, so a deploy of many instances sends a burst.
	workflowRegisterRateLimit = 600
)

// RegisterWorkflowsRequest is the body of a registration, as the protocol's register-request.json has it.
type RegisterWorkflowsRequest struct {
	Protocol      string                      `json:"protocol" doc:"The workflow protocol version the SDK speaks, such as 1.0."`
	CodeVersion   string                      `json:"code_version" doc:"The name of this build of the code, 1 to 128 characters."`
	SDK           *RegisterWorkflowsSDK       `json:"sdk,omitempty"`
	URL           string                      `json:"url" doc:"Where serve() answers. It must pass the SSRF guard."`
	SigningSecret string                      `json:"signing_secret,omitempty" doc:"32 to 4096 bytes. Without one a new endpoint gets a secret from Strait, shown once."`
	Activate      bool                        `json:"activate,omitempty" doc:"Make a known code version current again, for a rollback."`
	Workflows     []RegisterWorkflowsWorkflow `json:"workflows" doc:"1 to 100 workflows, registered all or none."`
}

// RegisterWorkflowsSDK names the SDK that registers.
type RegisterWorkflowsSDK struct {
	Name    string `json:"name,omitempty" maxLength:"64"`
	Version string `json:"version,omitempty" maxLength:"64"`
}

// RegisterWorkflowsWorkflow is one workflow of a registration.
type RegisterWorkflowsWorkflow struct {
	Slug         string          `json:"slug"`
	Name         string          `json:"name,omitempty"`
	Description  string          `json:"description,omitempty"`
	InputSchema  json.RawMessage `json:"input_schema,omitempty" doc:"A JSON Schema of the input. Absent accepts any input."`
	Retry        json.RawMessage `json:"retry,omitempty" doc:"The retry policy of a job and max_attempts."`
	BudgetMS     int64           `json:"budget_ms,omitempty"`
	TimeoutMS    int64           `json:"timeout_ms,omitempty"`
	RunTimeoutMS int64           `json:"run_timeout_ms,omitempty"`
	// VersionGonePolicy is a setting of the workflow, not part of its definition: changing it under a known code
	// version is no conflict.
	VersionGonePolicy string `json:"version_gone_policy,omitempty" enum:"move_on,hold" doc:"What a run does when the code of its version no longer answers: move_on pins it to the version that answers, hold pauses it until its version is back. Absent keeps the workflow's policy, which is move_on for a new workflow."`
}

// RegisterWorkflowsInput is a registration.
type RegisterWorkflowsInput struct {
	Body RegisterWorkflowsRequest
}

// RegisterWorkflowsResponse is the answer, as register-reply.json has it.
type RegisterWorkflowsResponse struct {
	Protocol      string                       `json:"protocol"`
	Notice        string                       `json:"notice,omitempty"`
	SigningSecret string                       `json:"signing_secret,omitempty" doc:"Only when Strait made the secret. It is shown once."`
	Workflows     []RegisteredWorkflowResponse `json:"workflows"`
}

// RegisteredWorkflowResponse is what a registration did with one workflow.
type RegisteredWorkflowResponse struct {
	Slug       string `json:"slug"`
	WorkflowID string `json:"workflow_id"`
	Status     string `json:"status" enum:"created,unchanged"`
	Current    bool   `json:"current"`
	// VersionGonePolicy is the policy of the workflow after the registration.
	VersionGonePolicy string `json:"version_gone_policy" enum:"move_on,hold" doc:"The policy of the workflow after the registration."`
}

// RegisterWorkflowsOutput is the answer of a registration.
type RegisterWorkflowsOutput struct {
	Body *RegisterWorkflowsResponse
}

func (s *Server) handleRegisterWorkflows(ctx context.Context, input *RegisterWorkflowsInput) (*RegisterWorkflowsOutput, error) {
	if s.workflows == nil {
		return nil, huma.Error503ServiceUnavailable("workflows are not available")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	body := &input.Body
	req := &workflows.RegisterRequest{
		Protocol: body.Protocol, CodeVersion: body.CodeVersion, URL: body.URL, SigningSecret: body.SigningSecret,
		Activate: body.Activate, MayChangeTargets: s.hasProjectPermission(ctx, domain.PermissionSecretsWrite),
		Workflows: make([]domain.WorkflowDefinitionInput, len(body.Workflows)),
	}
	if body.SDK != nil {
		req.SDKName, req.SDKVersion = body.SDK.Name, body.SDK.Version
	}
	for i := range body.Workflows {
		w := &body.Workflows[i]
		req.Workflows[i] = domain.WorkflowDefinitionInput{
			Slug: w.Slug, Name: w.Name, Description: w.Description, InputSchema: w.InputSchema, Retry: w.Retry,
			BudgetMS: w.BudgetMS, TimeoutMS: w.TimeoutMS, RunTimeoutMS: w.RunTimeoutMS,
			VersionGone: domain.VersionGonePolicy(w.VersionGonePolicy),
		}
	}
	reply, err := s.workflows.Register(ctx, scope, req)
	if err != nil {
		return nil, workflowAPIError(err)
	}
	out := &RegisterWorkflowsResponse{
		Protocol: reply.Protocol, Notice: reply.Notice, SigningSecret: reply.SigningSecret,
		Workflows: make([]RegisteredWorkflowResponse, len(reply.Workflows)),
	}
	for i, w := range reply.Workflows {
		out.Workflows[i] = RegisteredWorkflowResponse{
			Slug: w.Slug, WorkflowID: w.WorkflowID, Status: w.Status, Current: w.Current,
			VersionGonePolicy: string(w.VersionGone),
		}
	}
	return &RegisterWorkflowsOutput{Body: out}, nil
}

// GetWorkflowInput names a workflow.
type GetWorkflowInput struct {
	WorkflowID string `path:"workflow_id"`
}

// WorkflowVersionResponse is the code version new runs of a workflow start on. It carries no secret.
type WorkflowVersionResponse struct {
	ID          string    `json:"id"`
	CodeVersion string    `json:"code_version"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Mode        string    `json:"mode" enum:"http,worker" doc:"http calls the registered url; worker sends the call to a worker of the queue"`
	URL         string    `json:"url,omitempty"`
	Queue       string    `json:"queue,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// WorkflowResponse is a code-first workflow and its settings.
type WorkflowResponse struct {
	ID                   string                   `json:"id"`
	Slug                 string                   `json:"slug"`
	EnvironmentID        string                   `json:"environment_id,omitempty"`
	Enabled              bool                     `json:"enabled"`
	VersionGonePolicy    string                   `json:"version_gone_policy" enum:"move_on,hold" doc:"What a run does when the code of its version no longer answers"`
	MaxConcurrency       int                      `json:"max_concurrency,omitempty" doc:"0 or absent for no limit"`
	MaxConcurrencyPerKey int                      `json:"max_concurrency_per_key,omitempty" doc:"0 or absent for no limit"`
	ArchivedAt           *time.Time               `json:"archived_at,omitempty"`
	CreatedAt            time.Time                `json:"created_at"`
	UpdatedAt            time.Time                `json:"updated_at"`
	CurrentVersion       *WorkflowVersionResponse `json:"current_version,omitempty" doc:"Absent only while the project is purged"`
}

// GetWorkflowOutput is the answer of a read.
type GetWorkflowOutput struct {
	Body *WorkflowResponse
}

func (s *Server) handleGetWorkflow(ctx context.Context, input *GetWorkflowInput) (*GetWorkflowOutput, error) {
	if s.workflows == nil {
		return nil, huma.Error503ServiceUnavailable("workflows are not available")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	w, err := s.workflows.Get(ctx, scope, input.WorkflowID, "")
	if err != nil {
		return nil, workflowAPIError(err)
	}
	return &GetWorkflowOutput{Body: workflowResponse(w)}, nil
}

//nolint:nilaway // A read or a change that returns no error returns its workflow.
func workflowResponse(w *domain.Workflow) *WorkflowResponse {
	out := &WorkflowResponse{
		ID: w.ID, Slug: w.Slug, EnvironmentID: w.EnvironmentID, Enabled: w.Enabled, VersionGonePolicy: string(w.VersionGone),
		MaxConcurrency: w.MaxConcurrency, MaxConcurrencyPerKey: w.MaxConcurrencyPerKey, ArchivedAt: w.ArchivedAt,
		CreatedAt: w.CreatedAt, UpdatedAt: w.UpdatedAt,
	}
	if v := &w.Current; v.ID != "" {
		out.CurrentVersion = &WorkflowVersionResponse{
			ID: v.ID, CodeVersion: v.CodeVersion, Name: v.Definition.Name, Description: v.Definition.Description,
			Mode: string(v.Target.Mode), URL: v.Target.URL, Queue: v.Target.Queue, CreatedAt: v.CreatedAt,
		}
	}
	return out
}

// TriggerWorkflowRequest is the body of a trigger.
type TriggerWorkflowRequest struct {
	Payload        json.RawMessage `json:"payload,omitempty" doc:"The input of the run, at most 10 MiB of JSON. An input over 256 KiB is kept in object storage, and a server without object storage refuses it with too_large. It must match the input schema of the current version."`
	IdempotencyKey string          `json:"idempotency_key,omitempty" maxLength:"255" doc:"A trigger with a key used in the last 24 hours, or by a run still open, returns that run."`
	Priority       int             `json:"priority,omitempty" minimum:"0" maximum:"10"`
	ConcurrencyKey string          `json:"concurrency_key,omitempty" maxLength:"256"`
	TTLSecs        int             `json:"ttl_secs,omitempty" minimum:"0" maximum:"2592000" doc:"The start window: a run not started by then ends expired, with no call. 0 means none."`
}

// TriggerWorkflowInput is a trigger.
type TriggerWorkflowInput struct {
	WorkflowID      string `path:"workflow_id"`
	IdempotencyKey  string `header:"Idempotency-Key"`
	XIdempotencyKey string `header:"X-Idempotency-Key" doc:"The older name of Idempotency-Key, read only without it."`
	Body            TriggerWorkflowRequest
}

// WorkflowRunResponse is a workflow run as a trigger made it.
type WorkflowRunResponse struct {
	ID             string     `json:"id"`
	WorkflowID     string     `json:"workflow_id"`
	VersionID      string     `json:"version_id"`
	CodeVersion    string     `json:"code_version"`
	Status         string     `json:"status"`
	IdempotencyKey string     `json:"idempotency_key,omitempty"`
	ExpiresAt      *time.Time `json:"expires_at,omitempty"`
	DeadlineAt     *time.Time `json:"deadline_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	TraceID        string     `json:"trace_id,omitempty" doc:"W3C trace id of the run. Every call Strait makes for the run carries it in traceparent. Absent when the run started with no trace."`
	// Created is false when the idempotency key returned the run of an earlier trigger.
	Created bool `json:"created"`
}

// TriggerWorkflowOutput is the answer of a trigger.
type TriggerWorkflowOutput struct {
	Body *WorkflowRunResponse
}

func (s *Server) handleTriggerWorkflow(ctx context.Context, input *TriggerWorkflowInput) (*TriggerWorkflowOutput, error) {
	if s.workflows == nil {
		return nil, huma.Error503ServiceUnavailable("workflows are not available")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	req := workflowTriggerOf(input.WorkflowID, &input.Body, cmp.Or(input.IdempotencyKey, input.XIdempotencyKey))
	req.CreatedBy = actorFromContext(ctx)
	req.Admit = s.admitWorkflowRun(req.Priority)
	if req.Asked, err = s.askedFor(ctx, domain.AuditActionWorkflowTriggered, map[string]any{fieldPriority: req.Priority}); err != nil {
		return nil, err
	}
	var run *domain.WorkflowRun
	fresh := false
	if large := largeWorkflowInputOf(ctx); large != nil && large.earlier != nil {
		// The idempotency key answered with this run before the input was uploaded: the trigger writes nothing.
		run = large.earlier
	} else {
		if large != nil {
			ref := large.ref
			req.Payload, req.PayloadRef, req.RunID = large.document, &ref, large.runID
		}
		run, fresh, err = s.workflows.Trigger(ctx, scope, req)
	}
	if err != nil {
		return nil, s.workflowTriggerAPIError(err)
	}
	if fresh {
		markRequestAudited(ctx)
	}
	return &TriggerWorkflowOutput{Body: &WorkflowRunResponse{
		ID: run.ID, WorkflowID: run.WorkflowID, VersionID: run.VersionID, CodeVersion: run.CodeVersion, Status: string(run.State),
		IdempotencyKey: run.IdempotencyKey, ExpiresAt: run.ExpiresAt, DeadlineAt: run.DeadlineAt, CreatedAt: run.CreatedAt,
		TraceID: run.TraceID, Created: fresh,
	}}, nil
}

// admitWorkflowRun holds the limits of a job trigger for a workflow run, in the transaction that creates it: the
// dispatch priority, the daily cost budget, and the run quotas under the project's admission lock (specs/admission,
// WorkflowAdmits). A workflow has no rate limit of its own.
func (s *Server) admitWorkflowRun(priority int) func(ctx context.Context, tx store.DBTX, projectID string) error {
	return func(ctx context.Context, tx store.DBTX, projectID string) error {
		if err := s.checkTriggerDispatchPriority(ctx, projectID, priority); err != nil {
			return err
		}
		return s.admitWorkflowRunQuotas(ctx, tx, projectID)
	}
}

// admitWorkflowRunQuotas holds the daily cost budget and the run quotas of the project in tx.
func (s *Server) admitWorkflowRunQuotas(ctx context.Context, tx store.DBTX, projectID string) error {
	if s.quotaCache == nil {
		return nil
	}
	quota, err := s.quotaCache.Get(ctx, projectID)
	if err != nil {
		return internalError("failed to load project quota", err)
	}
	if err := s.checkTriggerDailyCostBudget(ctx, projectID, quota); err != nil {
		return err
	}
	return s.triggerAdmission().GuardProject(ctx, tx, projectID, quota)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// workflowAPIError answers a refusal of the workflows service with its protocol code, and a
// refusal of the usage meter, which counts a new run, as every run create answers it. Any other
// error is a 500 that names no detail.
func workflowAPIError(err error) error {
	if usageErr := usageAPIError(err); usageErr != nil {
		return usageErr
	}
	refusal, ok := errors.AsType[*workflows.Error](err)
	if !ok {
		return err
	}
	apiErr := APIError{Code: refusal.Code, Message: refusal.Message, Field: refusal.Field}
	if refusal.Field != "" {
		apiErr.Details = []string{"field: " + refusal.Field}
	}
	return &typedAPIError{status: refusal.Status, apiError: apiErr}
}
