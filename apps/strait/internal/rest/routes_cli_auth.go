package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerCLIAuth(t *Table) {
	Add(t, Op[DeviceCodeInput, DeviceCodeOutput]{
		ID: "create-device-code", Method: http.MethodPost, Path: "/v2/device-codes",
		Summary: "Request a device authorization code", Tag: tagCLIAuth,
		Description: "Initiates the device authorization flow by generating a device code and user code.",
		Plane:       PlaneDeviceLogin, Permission: NoPermission("The device has no key yet: a person approves its code."),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleDeviceCode,
	})

	Add(t, Op[DeviceTokenInput, DeviceTokenOutput]{
		ID: "poll-device-token", Method: http.MethodPost, Path: "/v2/device-codes/token",
		Summary: "Poll for device token", Tag: tagCLIAuth,
		Description: "Polls for the authorization token after the user approves the device code.",
		Plane:       PlaneDeviceLogin, Permission: NoPermission("The device has no key yet: a person approves its code."),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleDeviceToken,
	})

	Add(t, Op[ApproveDeviceCodeInput, ApproveDeviceCodeOutput]{
		ID: "approve-device-code", Method: http.MethodPost, Path: "/v2/device-codes/approve",
		Summary: "Approve a device code", Tag: tagCLIAuth,
		Description: "Approves a pending device code, authorizing the CLI session.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAPIKeysManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleApproveDeviceCode,
	})
}
