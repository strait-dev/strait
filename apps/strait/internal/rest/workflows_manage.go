package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// workflowStore is what the routes that read and manage workflows need of the store. A change reports false when the
// workflow was so already.
type workflowStore interface {
	GetWorkflow(ctx context.Context, scope store.TenantScope, workflowID, slug string) (*domain.Workflow, error)
	ListWorkflows(ctx context.Context, scope store.TenantScope, filter store.WorkflowFilter) ([]domain.Workflow, error)
	SetWorkflowEnabled(ctx context.Context, scope store.TenantScope, workflowID string, enabled bool) (*domain.Workflow, bool, error)
	SetWorkflowArchived(ctx context.Context, scope store.TenantScope, workflowID string, archived bool) (*domain.Workflow, bool, error)
	ListWorkflowVersions(ctx context.Context, scope store.TenantScope, workflowID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowVersion, error)
	GetWorkflowVersion(ctx context.Context, scope store.TenantScope, workflowID, versionID string) (*domain.WorkflowVersion, error)
}

var _ workflowStore = (*store.Queries)(nil)

// workflowsAPI lists and manages the workflows that a deploy registered. A run goes on whatever is done to its
// workflow: what stops is the start of new ones.
type workflowsAPI struct{ s *Server }

//nolint:maintidx // It is the list of the routes of workflows.
func (a workflowsAPI) register(t *Table) {
	Add(t, Op[listWorkflowsInput, listWorkflowsOutput]{
		ID: "list-workflows", Method: http.MethodGet, Path: "/v2/workflows",
		Summary: "List workflows", Tag: tagWorkflows,
		Description: "Returns the workflows of the project, newest first, with their settings and the code version new runs start on. Disabled and archived ones are among them, unless a filter leaves them out. An API key bound to one environment sees the workflows of that environment.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWorkflowsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeRateLimited, CodeInternalError},
		Handle: a.list,
	})

	Add(t, Op[updateWorkflowInput, GetWorkflowOutput]{
		ID: "update-workflow", Method: http.MethodPatch, Path: "/v2/workflows/{workflow_id}",
		Summary: "Turn a workflow on or off", Tag: tagWorkflows,
		Description: "Changes the fields that are sent. A workflow that is off takes no trigger and its schedules do not fire. Its runs go on.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWorkflowsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: a.update,
	})

	Add(t, Op[workflowIDInput, GetWorkflowOutput]{
		ID: "archive-workflow", Method: http.MethodPost, Path: "/v2/workflows/{workflow_id}/archive",
		Summary: "Archive a workflow", Tag: tagWorkflows,
		Description: "Takes a workflow out of use: it takes no trigger and its schedules do not fire, until it is unarchived or its code is registered again. Its runs go on.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWorkflowsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.archive,
	})

	Add(t, Op[workflowIDInput, GetWorkflowOutput]{
		ID: "unarchive-workflow", Method: http.MethodPost, Path: "/v2/workflows/{workflow_id}/unarchive",
		Summary: "Take a workflow back from the archive", Tag: tagWorkflows,
		Description: "Lets an archived workflow take triggers again, if it is enabled.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWorkflowsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.unarchive,
	})

	Add(t, Op[listWorkflowVersionsInput, listWorkflowVersionsOutput]{
		ID: "list-workflow-versions", Method: http.MethodGet, Path: "/v2/workflows/{workflow_id}/versions",
		Summary: "List the code versions of a workflow", Tag: tagWorkflows,
		Description: "Returns the code versions that were registered for a workflow, newest first.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWorkflowsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.versions,
	})

	Add(t, Op[workflowVersionInput, workflowVersionOutput]{
		ID: "get-workflow-version", Method: http.MethodGet, Path: "/v2/workflows/{workflow_id}/versions/{workflow_version_id}",
		Summary: "Get a code version of a workflow", Tag: tagWorkflows,
		Plane: PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWorkflowsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.version,
	})
}

type listWorkflowsInput struct {
	Enabled  string `query:"enabled" enum:"true,false" doc:"Only the workflows that are on, or off"`
	Archived string `query:"archived" enum:"true,false" doc:"Only the archived workflows, or the ones that are not"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}

type listWorkflowsOutput struct{ Body Page[*WorkflowResponse] }

type workflowIDInput struct {
	ID string `path:"workflow_id"`
}

// UpdateWorkflowRequest is the body of a change. A field that is left out stays.
type UpdateWorkflowRequest struct {
	Enabled *bool `json:"enabled,omitempty" patch:"set"`
}

type updateWorkflowInput struct {
	ID   string `path:"workflow_id"`
	Body UpdateWorkflowRequest
}

type listWorkflowVersionsInput struct {
	ID     string `path:"workflow_id"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

type listWorkflowVersionsOutput struct {
	Body Page[*WorkflowVersionResponse]
}

type workflowVersionInput struct {
	ID        string `path:"workflow_id"`
	VersionID string `path:"workflow_version_id"`
}

// WorkflowVersionDetail is one code version with what its registration said of it.
type WorkflowVersionDetail struct {
	WorkflowVersionResponse

	WorkflowID  string          `json:"workflow_id"`
	InputSchema json.RawMessage `json:"input_schema,omitempty" doc:"The JSON Schema of the input. Absent accepts any input."`
	Protocol    string          `json:"protocol"`
	SDKName     string          `json:"sdk_name,omitempty"`
	SDKVersion  string          `json:"sdk_version,omitempty"`

	MaxAttempts    int                 `json:"max_attempts" doc:"How many calls in a row may fail and save nothing."`
	RetryPolicy    *domain.RetryPolicy `json:"retry_policy,omitempty" doc:"Absent for the default policy."`
	BudgetSecs     int64               `json:"budget_secs,omitempty" doc:"How long one call may work before it has to answer. Absent for the default of the server. Rounded up to whole seconds, as the other times here."`
	TimeoutSecs    int64               `json:"timeout_secs,omitempty" doc:"How long one call may take. Absent for the default of the server."`
	RunTimeoutSecs int64               `json:"run_timeout_secs,omitempty" doc:"How long a run may take, waits included. Absent for no limit."`
}

type workflowVersionOutput struct{ Body *WorkflowVersionDetail }

func shownWorkflowVersion(v *domain.WorkflowVersion) *WorkflowVersionResponse {
	return &WorkflowVersionResponse{
		ID: v.ID, CodeVersion: v.CodeVersion, Name: v.Definition.Name,
		Description: v.Definition.Description, Mode: string(v.Target.Mode), URL: v.Target.URL, Queue: v.Target.Queue,
		CreatedAt: v.CreatedAt,
	}
}

func (a workflowsAPI) list(ctx context.Context, input *listWorkflowsInput) (*listWorkflowsOutput, error) {
	workflows, scope, err := areaRead[workflowStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	filter := store.WorkflowFilter{Limit: limit + 1, Cursor: cursor}
	if filter.Enabled, err = boolFilter(fieldEnabled, input.Enabled); err != nil {
		return nil, err
	}
	if filter.Archived, err = boolFilter("archived", input.Archived); err != nil {
		return nil, err
	}
	page, err := workflows.ListWorkflows(ctx, scope, filter) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, workflowStoreError(err, "failed to list workflows")
	}
	return &listWorkflowsOutput{Body: pageOf(page, limit, workflowResponse, func(w *domain.Workflow) string {
		return rowCursor(w.CreatedAt, w.ID)
	})}, nil
}

func (a workflowsAPI) update(ctx context.Context, input *updateWorkflowInput) (*GetWorkflowOutput, error) {
	enabled := input.Body.Enabled
	entry := auditEntry{action: domain.AuditActionWorkflowUpdated, details: map[string]any{fieldChangedFields: []string{fieldEnabled}}}
	return a.change(ctx, input.ID, entry, func(workflows workflowStore, scope store.TenantScope) (*domain.Workflow, bool, error) {
		if enabled == nil {
			w, err := workflows.GetWorkflow(ctx, scope, input.ID, "")
			return w, false, err
		}
		return workflows.SetWorkflowEnabled(ctx, scope, input.ID, *enabled)
	})
}

func (a workflowsAPI) archive(ctx context.Context, input *workflowIDInput) (*GetWorkflowOutput, error) {
	return a.setArchived(ctx, input.ID, true, domain.AuditActionWorkflowArchived)
}

func (a workflowsAPI) unarchive(ctx context.Context, input *workflowIDInput) (*GetWorkflowOutput, error) {
	return a.setArchived(ctx, input.ID, false, domain.AuditActionWorkflowUnarchived)
}

func (a workflowsAPI) setArchived(ctx context.Context, id string, archived bool, action string) (*GetWorkflowOutput, error) {
	return a.change(ctx, id, auditEntry{action: action}, func(workflows workflowStore, scope store.TenantScope) (*domain.Workflow, bool, error) {
		return workflows.SetWorkflowArchived(ctx, scope, id, archived)
	})
}

// change runs one change of a workflow and answers the workflow after it. One that changed nothing leaves no entry.
func (a workflowsAPI) change(ctx context.Context, id string, entry auditEntry,
	change func(workflowStore, store.TenantScope) (*domain.Workflow, bool, error),
) (*GetWorkflowOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	var workflow *domain.Workflow
	entry.resource, entry.id = fieldWorkflow, &id
	err = writeRecorded(ctx, a.s, entry, func(workflows workflowStore) (changed bool, err error) {
		workflow, changed, err = change(workflows, scope)
		return changed, err
	})
	if err != nil {
		return nil, workflowStoreError(err, "failed to change workflow")
	}
	return &GetWorkflowOutput{Body: workflowResponse(workflow)}, nil
}

func (a workflowsAPI) versions(ctx context.Context, input *listWorkflowVersionsInput) (*listWorkflowVersionsOutput, error) {
	workflows, scope, err := areaRead[workflowStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	page, err := workflows.ListWorkflowVersions(ctx, scope, input.ID, limit+1, cursor) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, workflowStoreError(err, "failed to list workflow versions")
	}
	return &listWorkflowVersionsOutput{Body: pageOf(page, limit, shownWorkflowVersion, func(v *domain.WorkflowVersion) string {
		return rowCursor(v.CreatedAt, v.ID)
	})}, nil
}

func (a workflowsAPI) version(ctx context.Context, input *workflowVersionInput) (*workflowVersionOutput, error) {
	workflows, scope, err := areaRead[workflowStore](ctx, a.s)
	if err != nil {
		return nil, err
	}
	v, err := workflows.GetWorkflowVersion(ctx, scope, input.ID, input.VersionID) //nolint:nilaway // areaRead gives a store whenever it gives no error.
	if err != nil {
		return nil, workflowStoreError(err, "failed to get workflow version")
	}
	retry, err := shownRetryPolicy(v.Definition.Retry)
	if err != nil {
		return nil, internalError("failed to get workflow version", err)
	}
	return &workflowVersionOutput{Body: &WorkflowVersionDetail{
		WorkflowVersionResponse: *shownWorkflowVersion(v), WorkflowID: v.WorkflowID,
		InputSchema: v.Definition.InputSchema, Protocol: v.Protocol, SDKName: v.SDKName, SDKVersion: v.SDKVersion,
		MaxAttempts: v.Definition.MaxAttempts, RetryPolicy: retry, BudgetSecs: secsRoundedUp(v.Definition.Budget),
		TimeoutSecs: secsRoundedUp(v.Definition.Timeout), RunTimeoutSecs: secsRoundedUp(v.Definition.RunTimeout),
	}}, nil
}

func shownRetryPolicy(stored json.RawMessage) (*domain.RetryPolicy, error) {
	if noJSONNull(stored) == nil {
		return nil, nil //nolint:nilnil // a version without a policy follows the default
	}
	var policy domain.RetryPolicy
	if err := json.Unmarshal(stored, &policy); err != nil {
		return nil, fmt.Errorf("read the retry policy of a workflow version: %w", err)
	}
	return &policy, nil
}

// secsRoundedUp is a time of a registration, which counts in milliseconds, in the seconds of the API.
func secsRoundedUp(d time.Duration) int64 { return int64((d + time.Second - 1) / time.Second) }

func workflowStoreError(err error, failed string) error {
	switch {
	case errors.Is(err, store.ErrWorkflowNotFound):
		return huma.Error404NotFound("workflow not found")
	case errors.Is(err, store.ErrWorkflowVersionNotFound):
		return huma.Error404NotFound("workflow version not found")
	default:
		return internalError(failed, err)
	}
}
