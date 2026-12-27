package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerApprovals(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/approvals"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/approval-routes"})

	Add(t, Op[ListApprovalsInput, ListApprovalsOutput]{
		ID: "list-approvals", Method: http.MethodGet, Path: "/v2/approvals",
		Summary: "List approvals", Tag: tagApprovals,
		Description: "Returns the approvals the caller may see, newest first: those they may answer, asked for or answered. An admin of the project sees every one, and so does an owner or admin of the organization, whatever their project role. can_approve and can_reject say what the caller may answer now. Requires the approvals:read permission.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionApprovalsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleListApprovals,
	})

	Add(t, Op[GetApprovalInput, GetApprovalOutput]{
		ID: "get-approval", Method: http.MethodGet, Path: "/v2/approvals/{approval_id}",
		Summary: "Get approval", Tag: tagApprovals,
		Description: "Returns one approval with its decision. An approval the caller may not see is not found. Requires the approvals:read permission.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionApprovalsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleGetApproval,
	})

	// A repeat returns the first answer without the idempotency middleware.
	Add(t, Op[DecideApprovalInput, DecideApprovalOutput]{
		ID: "decide-approval", Method: http.MethodPost, Path: "/v2/approvals/{approval_id}/decide",
		Summary: "Decide approval", Tag: tagApprovals,
		Description: "Approves or rejects an approval that waits. The caller must be one of its approvers and hold approvals:decide; a held action takes the answer of a person, never of a key. Who asked for the approval can reject it and not approve it, unless the project allows that. The same answer again returns the first one with repeated set, and so does any request with the same Idempotency-Key. It returns 409 when somebody else has decided, the time has passed or the run has ended.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionApprovalsDecide), Limit: PerMinute(approvalDecideRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleDecideApproval,
	})

	Add(t, Op[ListApprovalRoutesInput, ListApprovalRoutesOutput]{
		ID: "list-approval-routes", Method: http.MethodGet, Path: "/v2/approval-routes",
		Summary: "List approval routes", Tag: tagApprovals,
		Description: "Returns the approval routes of the project, oldest first. Routes have no effect today: no approval reads them, and the approvals of a pipeline step use the approvers of the step. Requires the approvals:read permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionApprovalsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleListApprovalRoutes,
	})

	Add(t, Op[CreateApprovalRouteInput, ApprovalRouteOutput]{
		ID: "create-approval-route", Method: http.MethodPost, Path: "/v2/approval-routes",
		Summary: "Create approval route", Tag: tagApprovals,
		Description: "Creates a route that says who decides the approvals of a tool, a risk tier or a tag, and how long they have. Routes have no effect today: no approval reads them, and the approvals of a pipeline step use the approvers of the step. Requires the rbac:manage permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Idempotent: true, Limit: PerMinute(rbacWriteRateLimit),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeConflict, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleCreateApprovalRoute,
	})

	Add(t, Op[ApprovalRouteInput, ApprovalRouteOutput]{
		ID: "get-approval-route", Method: http.MethodGet, Path: "/v2/approval-routes/{approval_route_id}",
		Summary: "Get approval route", Tag: tagApprovals,
		Description: "Returns one approval route. Routes have no effect today: no approval reads them, and the approvals of a pipeline step use the approvers of the step. Requires the approvals:read permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionApprovalsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleGetApprovalRoute,
	})

	Add(t, Op[UpdateApprovalRouteInput, ApprovalRouteOutput]{
		ID: "update-approval-route", Method: http.MethodPatch, Path: "/v2/approval-routes/{approval_route_id}",
		Summary: "Replace approval route", Tag: tagApprovals,
		Description: "Replaces an approval route. Routes have no effect today: no approval reads them, and the approvals of a pipeline step use the approvers of the step. Requires the rbac:manage permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Limit: PerMinute(rbacWriteRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleUpdateApprovalRoute,
	})

	Add(t, Op[ApprovalRouteInput, struct{}]{
		ID: "delete-approval-route", Method: http.MethodDelete, Path: "/v2/approval-routes/{approval_route_id}",
		Summary: "Archive approval route", Tag: tagApprovals,
		Description: "Archives an approval route. Routes have no effect today: no approval reads them, and the approvals of a pipeline step use the approvers of the step. Requires the rbac:manage permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Limit: PerMinute(rbacWriteRateLimit),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleArchiveApprovalRoute,
	})

	Add(t, Op[struct{}, ApprovalSettingsOutput]{
		ID: "get-approval-settings", Method: http.MethodGet, Path: "/v2/settings/approvals",
		Summary: "Get approval settings", Tag: tagApprovals,
		Description: "Returns the approval settings of the project. Requires the approvals:read permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionApprovalsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleGetApprovalSettings,
	})

	Add(t, Op[ApprovalSettingsInput, ApprovalSettingsOutput]{
		ID: "update-approval-settings", Method: http.MethodPatch, Path: "/v2/settings/approvals",
		Summary: "Replace approval settings", Tag: tagApprovals,
		Description: "Replaces the approval settings of the project: whether a person may approve what they asked for, and the reason codes of the project. Requires the rbac:manage permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Limit: PerMinute(rbacWriteRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleUpdateApprovalSettings,
	})
}
