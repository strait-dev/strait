package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerDeployments(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/deployments", NeedsProject: true})

	Add(t, Op[CreateDeploymentVersionInput, CreateDeploymentVersionOutput]{
		ID: "create-deployment", Method: http.MethodPost, Path: "/v2/deployments",
		Summary: "Create a deployment version", Tag: tagDeployments,
		Description: "Creates a draft deployment for an environment label. With manifest_format bundle the manifest is a bundle: it is checked here, and it must hold no secret value, because the manifest is kept as it was sent. A bundle cannot use the canary strategy, and a key bound to one environment cannot send one. The answer has manifest_checksum, which the server makes from the manifest.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeploymentsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateDeploymentVersion,
	})

	Add(t, Op[ListDeploymentVersionsInput, ListDeploymentVersionsOutput]{
		ID: "list-deployments", Method: http.MethodGet, Path: "/v2/deployments",
		Summary: "List deployment versions", Tag: tagDeployments,
		Description: "Returns a paginated list of deployment versions.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeploymentsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListDeploymentVersions,
	})

	Add(t, Op[FinalizeDeploymentVersionInput, FinalizeDeploymentVersionOutput]{
		ID: "finalize-deployment", Method: http.MethodPost, Path: "/v2/deployments/{deployment_id}/finalize",
		Summary: "Finalize a deployment version", Tag: tagDeployments,
		Description: "Finalizes a draft, after which it can be promoted. Send the manifest_checksum you expect to be sure of what you finalize: another one is answered with 409, and the deployment stays a draft.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeploymentsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleFinalizeDeploymentVersion,
	})

	// A bundle is applied here, so the limit is the one of the apply.
	Add(t, Op[PromoteDeploymentVersionInput, PromoteDeploymentVersionOutput]{
		ID: "promote-deployment", Method: http.MethodPost, Path: "/v2/deployments/{deployment_id}/promote",
		Summary: "Promote a deployment version", Tag: tagDeployments,
		Description: "Makes a finalized deployment the active one of its environment label. When the manifest is a bundle, the same transaction applies it to the project, as the bundle apply route does and with the same permissions: the deployment is active and its resources are written, or nothing changed. Only one environment label of a project can have an active deployment with a bundle, and a second one is answered with 409.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeploymentsWrite), Limit: PerMinute(bundleRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handlePromoteDeploymentVersion,
	})

	Add(t, Op[RollbackDeploymentVersionInput, RollbackDeploymentVersionOutput]{
		ID: "rollback-deployment", Method: http.MethodPost, Path: "/v2/deployments/{deployment_id}/rollback",
		Summary: "Rollback a deployment version", Tag: tagDeployments,
		Description: "Makes the earlier deployment you name the active one again. When the manifest is a bundle, the same transaction applies it to the project, as the bundle apply route does and with the same permissions: the deployment is active and its resources are written, or nothing changed. Resources that the newer deployment added stay, because a bundle deletes nothing. A rollback that would have to remove a pipeline step is refused as a whole. The replaced_deployment_id of a deployment names the one before it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionDeploymentsWrite), Limit: PerMinute(bundleRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleRollbackDeploymentVersion,
	})
}
