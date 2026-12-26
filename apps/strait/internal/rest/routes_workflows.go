package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerWorkflows(t *Table) {
	Add(t, Op[RegisterWorkflowsInput, RegisterWorkflowsOutput]{
		ID: "register-workflows", Method: http.MethodPost, Path: "/v2/workflows/register",
		Summary: "Register workflows", Tag: tagWorkflows,
		Description: "Registers the code-first workflows of one build (its code_version) and the endpoint that runs them. A new code version becomes current; a known one with the same definition changes nothing, and with another definition answers 409 code_version_conflict. Changing the address or the secret of an endpoint or workflow that exists also needs secrets:write.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWorkflowsWrite), Limit: PerMinute(workflowRegisterRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleRegisterWorkflows,
	})

	Add(t, Op[TriggerWorkflowInput, TriggerWorkflowOutput]{
		ID: "trigger-workflow", Method: http.MethodPost, Path: "/v2/workflows/{workflow_id}/trigger",
		Summary: "Trigger a workflow", Tag: tagWorkflows,
		Description: "Creates a run of the workflow, pinned to its current code version. A disabled or archived workflow answers 409, and one of another project or environment 404. The run counts against the project's run quotas as a job run does: a trigger at a quota answers 429.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWorkflowsTrigger), Limit: LimitTrigger,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodePayloadTooLarge, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleTriggerWorkflow,
	})

	Add(t, Op[GetWorkflowInput, GetWorkflowOutput]{
		ID: "get-workflow", Method: http.MethodGet, Path: "/v2/workflows/{workflow_id}",
		Summary: "Get a workflow", Tag: tagWorkflows,
		Description: "Returns a code-first workflow, with its settings and the code version new runs start on. Needs workflows:read.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWorkflowsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleGetWorkflow,
	})

	endpointSyncAPI{s}.register(t)
}
