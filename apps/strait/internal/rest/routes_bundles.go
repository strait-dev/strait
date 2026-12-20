package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerBundles(t *Table) {
	Add(t, Op[CheckBundleInput, CheckBundleOutput]{
		ID: "check-bundle", Method: http.MethodPost, Path: "/v2/bundles/check",
		Summary: "Check a bundle", Tag: tagBundles,
		Description: "Compares a bundle with the project and returns what an apply would create, update and leave alone, with a checksum that names the result. Writes nothing. Needs deployments:read, and the read permission of every kind of resource in the bundle. A key bound to one environment is refused.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeploymentsRead), Limit: PerMinute(bundleRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeConflict, CodePayloadTooLarge, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: s.handleCheckBundle,
	})

	Add(t, Op[ApplyBundleInput, ApplyBundleOutput]{
		ID: "apply-bundle", Method: http.MethodPost, Path: "/v2/bundles/apply",
		Summary: "Apply a bundle", Tag: tagBundles,
		Description: "Writes every change of a bundle, or none when one is refused. Takes the checksum of a check, and answers 409 when the project or the bundle changed since. Nothing is deleted. Needs deployments:write, the read and write permission of every kind of resource in the bundle, and secrets:write to set a variable or to change the endpoint of a job that has secrets. A key bound to one environment is refused. A repeated request with the same Idempotency-Key returns the first answer.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeploymentsWrite), Idempotent: true, Limit: PerMinute(bundleRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeConflict, CodePayloadTooLarge, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleApplyBundle,
	})
}
