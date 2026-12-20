package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerSecrets(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/secrets"})

	Add(t, Op[CreateSecretInput, CreateSecretOutput]{
		ID: "create-secret", Method: http.MethodPost, Path: "/v2/secrets",
		Summary: "Create a secret", Tag: tagSecrets,
		Description: "Creates a new encrypted secret for use in job payloads. Without a job_id it is an environment variable, which needs environments:write as well as secrets:write.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionSecretsWrite), Idempotent: true, Limit: PerMinute(secretWriteRateLimit),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeConflict, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleCreateSecret,
	})

	Add(t, Op[ListSecretsInput, ListSecretsOutput]{
		ID: "list-secrets", Method: http.MethodGet, Path: "/v2/secrets",
		Summary: "List secrets", Tag: tagSecrets,
		Description: "Returns all secrets in the current project. Values are redacted.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionSecretsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListSecrets,
	})

	Add(t, Op[GetSecretInput, GetSecretOutput]{
		ID: "get-secret", Method: http.MethodGet, Path: "/v2/secrets/{secret_id}",
		Summary: "Get a secret", Tag: tagSecrets,
		Description: "Returns metadata for a single secret. The encrypted and decrypted values are never included.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionSecretsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetSecret,
	})

	Add(t, Op[UpdateSecretInput, UpdateSecretOutput]{
		ID: "update-secret", Method: http.MethodPatch, Path: "/v2/secrets/{secret_id}",
		Summary: "Replace a secret value", Tag: tagSecrets,
		Description: "Seals a new value for an existing secret. The value is never returned. An environment variable needs environments:write as well as secrets:write.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionSecretsWrite), Limit: PerMinute(secretWriteRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleUpdateSecret,
	})

	Add(t, Op[DeleteSecretInput, struct{}]{
		ID: "delete-secret", Method: http.MethodDelete, Path: "/v2/secrets/{secret_id}",
		Summary: "Delete a secret", Tag: tagSecrets,
		Description: "Permanently deletes a secret. An environment variable needs environments:write as well as secrets:write.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionSecretsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteSecret,
	})
}
