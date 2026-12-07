package api

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
)

type createOIDCMappingRequest struct {
	ClaimName  string   `json:"claim_name" validate:"required,max=128" doc:"Token claim to match, such as sub or azp."`
	ClaimValue string   `json:"claim_value" validate:"required,max=512" doc:"Value the claim, or one entry of it, must equal."`
	RoleID     string   `json:"role_id" validate:"required" doc:"Project role that bounds what a matching token may do."`
	Scopes     []string `json:"scopes,omitempty" validate:"max=64" doc:"Narrows the role. Empty means the whole role."`
}

type CreateOIDCMappingInput struct{ Body createOIDCMappingRequest }
type CreateOIDCMappingOutput struct{ Body *domain.OIDCClaimMapping }

func (s *Server) handleCreateOIDCMapping(ctx context.Context, input *CreateOIDCMappingInput) (*CreateOIDCMappingOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	if !access.MachineClaimAllowed(req.ClaimName) {
		return nil, huma.Error400BadRequest(fmt.Sprintf("the claim %q is carried by every token and cannot be mapped", req.ClaimName))
	}
	if err := domain.ValidateScopes(req.Scopes); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	for _, requested := range req.Scopes {
		if !access.MachineScopeAllowed(requested) {
			return nil, huma.Error400BadRequest("a machine token cannot hold " + requested)
		}
	}
	role, err := s.store.GetProjectRole(ctx, scope, req.RoleID)
	if errors.Is(err, store.ErrRoleNotFound) {
		return nil, huma.Error404NotFound("role not found")
	}
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get role")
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
	granted := access.MappingScopes(*mapping)
	if len(granted) == 0 {
		return nil, huma.Error400BadRequest("the role gives a machine token none of these scopes")
	}
	if err := s.validateCallerCanGrantPermissions(ctx, granted); err != nil {
		return nil, err
	}
	if err := s.store.CreateOIDCClaimMapping(ctx, scope, mapping); err != nil {
		switch {
		case errors.Is(err, store.ErrOIDCMappingExists):
			return nil, huma.Error409Conflict(store.ErrOIDCMappingExists.Error())
		case errors.Is(err, store.ErrRoleNotFound):
			return nil, huma.Error404NotFound("role not found")
		}
		return nil, huma.Error500InternalServerError("failed to create claim mapping")
	}
	s.emitAuditEvent(ctx, domain.AuditActionOIDCMappingCreated, "oidc_mapping", mapping.ID, map[string]any{
		"claim_name": mapping.ClaimName, "claim_value": mapping.ClaimValue, "role_id": mapping.RoleID, "scopes": granted,
	})
	return &CreateOIDCMappingOutput{Body: mapping}, nil
}

type ListOIDCMappingsInput struct{}
type ListOIDCMappingsOutput struct {
	Body struct {
		Data []domain.OIDCClaimMapping `json:"data"`
	}
}

func (s *Server) handleListOIDCMappings(ctx context.Context, _ *ListOIDCMappingsInput) (*ListOIDCMappingsOutput, error) {
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	mappings, err := s.store.ListOIDCClaimMappings(ctx, scope)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list claim mappings")
	}
	out := &ListOIDCMappingsOutput{}
	out.Body.Data = mappings
	return out, nil
}

type DeleteOIDCMappingInput struct {
	MappingID string `path:"mappingID"`
}

func (s *Server) handleDeleteOIDCMapping(ctx context.Context, input *DeleteOIDCMappingInput) (*struct{}, error) {
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	if err := s.store.DeleteOIDCClaimMapping(ctx, scope, input.MappingID); err != nil {
		if errors.Is(err, store.ErrOIDCMappingNotFound) {
			return nil, huma.Error404NotFound("claim mapping not found")
		}
		return nil, huma.Error500InternalServerError("failed to delete claim mapping")
	}
	s.emitAuditEvent(ctx, domain.AuditActionOIDCMappingDeleted, "oidc_mapping", input.MappingID, nil)
	return nil, nil
}
