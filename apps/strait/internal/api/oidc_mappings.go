package api

import (
	"context"
	"errors"
	"fmt"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

type createOIDCMappingRequest struct {
	ClaimName  string   `json:"claim_name" validate:"required,max=128" doc:"Token claim to match, such as sub or azp."`
	ClaimValue string   `json:"claim_value" validate:"required,max=512" doc:"Value the claim, or one entry of it, must equal."`
	RoleID     string   `json:"role_id" validate:"required" doc:"Project role that bounds what a matching token may do."`
	Scopes     []string `json:"scopes,omitempty" validate:"max=64" doc:"Narrows the role. Empty means the whole role."`
}

type (
	CreateOIDCMappingInput  struct{ Body createOIDCMappingRequest }
	CreateOIDCMappingOutput struct{ Body *domain.OIDCClaimMapping }
)

func (s *Server) handleCreateOIDCMapping(ctx context.Context, input *CreateOIDCMappingInput) (*CreateOIDCMappingOutput, error) {
	if err := requireProjectWideScope(ctx, "OIDC mappings"); err != nil {
		return nil, err
	}
	req := input.Body
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	if err := checkMachineGrant(req.ClaimName, req.Scopes); err != nil {
		return nil, err
	}
	role, err := s.roleStore().GetProjectRole(ctx, scope, req.RoleID)
	if errors.Is(err, store.ErrRoleNotFound) {
		return nil, huma.Error404NotFound("role not found")
	}
	if err != nil {
		return nil, internalError("failed to get role", err)
	}
	rolePermissions, err := s.rolePermissionsIncludingParents(ctx, scope.ProjectID(), role.Permissions, role.ParentRoleID)
	if err != nil {
		return nil, err
	}
	mapping := &domain.OIDCClaimMapping{
		ClaimName:       req.ClaimName,
		ClaimValue:      req.ClaimValue,
		RoleID:          role.ID,
		Scopes:          req.Scopes,
		CreatedBy:       actorFromContext(ctx),
		RolePermissions: rolePermissions,
	}
	granted, err := s.storeOIDCMapping(ctx, scope, mapping)
	if err != nil {
		return nil, err
	}
	s.emitAuditEvent(ctx, domain.AuditActionOIDCMappingCreated, "oidc_mapping", mapping.ID, map[string]any{
		"claim_name": mapping.ClaimName, "claim_value": mapping.ClaimValue, "role_id": mapping.RoleID, fieldScopes: granted,
	})
	return &CreateOIDCMappingOutput{Body: mapping}, nil
}

// checkMachineGrant refuses a claim every token carries and a scope a machine
// token cannot hold.
func checkMachineGrant(claimName string, scopes []string) error {
	if !access.MachineClaimAllowed(claimName) {
		return huma.Error400BadRequest(fmt.Sprintf("the claim %q is carried by every token and cannot be mapped", claimName))
	}
	if err := domain.ValidateScopes(scopes); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	for _, requested := range scopes {
		if !access.MachineScopeAllowed(requested) {
			return huma.Error400BadRequest("a machine token cannot hold " + requested)
		}
	}
	return nil
}

// storeOIDCMapping saves a mapping that grants something the caller may pass on,
// and returns what it grants.
func (s *Server) storeOIDCMapping(ctx context.Context, scope store.ProjectScope, mapping *domain.OIDCClaimMapping) ([]string, error) {
	granted := access.MappingScopes(*mapping)
	if len(granted) == 0 {
		return nil, huma.Error400BadRequest("the role gives a machine token none of these scopes")
	}
	if err := s.validateCallerCanGrantPermissions(ctx, granted); err != nil {
		return nil, err
	}
	if err := s.oidcMappingStore().CreateOIDCClaimMapping(ctx, scope, mapping); err != nil {
		switch {
		case errors.Is(err, store.ErrOIDCMappingExists):
			return nil, huma.Error409Conflict(store.ErrOIDCMappingExists.Error())
		case errors.Is(err, store.ErrRoleNotFound):
			return nil, huma.Error404NotFound("role not found")
		}
		return nil, internalError("failed to create claim mapping", err)
	}
	return granted, nil
}

type (
	ListOIDCMappingsInput  struct{}
	ListOIDCMappingsOutput struct {
		Body struct {
			Data []domain.OIDCClaimMapping `json:"data"`
		}
	}
)

func (s *Server) handleListOIDCMappings(ctx context.Context, _ *ListOIDCMappingsInput) (*ListOIDCMappingsOutput, error) {
	if err := requireProjectWideScope(ctx, "OIDC mappings"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	mappings, err := s.oidcMappingStore().ListOIDCClaimMappings(ctx, scope)
	if err != nil {
		return nil, internalError("failed to list claim mappings", err)
	}
	out := &ListOIDCMappingsOutput{}
	out.Body.Data = mappings
	return out, nil
}

type DeleteOIDCMappingInput struct {
	MappingID string `path:"mappingID"`
}

func (s *Server) handleDeleteOIDCMapping(ctx context.Context, input *DeleteOIDCMappingInput) (*struct{}, error) {
	if err := requireProjectWideScope(ctx, "OIDC mappings"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	if err := s.oidcMappingStore().DeleteOIDCClaimMapping(ctx, scope, input.MappingID); err != nil {
		if errors.Is(err, store.ErrOIDCMappingNotFound) {
			return nil, huma.Error404NotFound("claim mapping not found")
		}
		return nil, internalError("failed to delete claim mapping", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionOIDCMappingDeleted, "oidc_mapping", input.MappingID, nil)
	return noBody[struct{}]()
}
