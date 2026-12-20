package rest

import (
	"context"
	"errors"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

type (
	GetMeInput  struct{}
	GetMeOutput struct{ Body Me }
)

// Me is the caller of the request.
type Me struct {
	Kind          string   `json:"kind" enum:"user,api_key,oidc_machine,internal" doc:"user is a signed-in person, oidc_machine a token that a claim mapping of the project admits, internal the internal secret"`
	ID            string   `json:"id,omitempty" doc:"The id of the person, of the API key, or of the subject of the token. The internal secret has one only when the request names a person"`
	ProjectID     string   `json:"project_id,omitempty" doc:"The project the request acts in"`
	EnvironmentID string   `json:"environment_id,omitempty" doc:"The one environment that the caller is bound to"`
	Role          *MeRole  `json:"role,omitempty" doc:"The role of a person in the project"`
	Permissions   []string `json:"permissions" doc:"What the caller may do in the project. * is everything"`
}

// MeRole is the caller's role.
type MeRole struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// handleGetMe says who the caller is. Everything in it is about the caller alone, so it needs no permission.
func (s *Server) handleGetMe(ctx context.Context, _ *GetMeInput) (*GetMeOutput, error) {
	actor := accessActor(ctx)
	me := Me{
		Kind: string(actor.Kind), ID: actor.ID, ProjectID: actor.ProjectID, EnvironmentID: actor.EnvironmentID,
		Permissions: append([]string{}, actor.Scopes...),
	}
	switch actor.Kind {
	case access.KindInternal:
		me.Permissions = []string{domain.PermissionAll}
	case access.KindAPIKey:
		me.ID = apiKeyIDFromContext(ctx)
	case access.KindUser:
		role, permissions, err := s.roleOfPerson(ctx, actor)
		if err != nil {
			return nil, err
		}
		me.Role, me.Permissions = role, permissions
	case access.KindMachine, access.KindSSEToken, access.KindRunToken, access.KindSupport:
	}
	return &GetMeOutput{Body: me}, nil
}

// roleOfPerson is the person's role in the project of the request, and what it permits as far as their token allows.
func (s *Server) roleOfPerson(ctx context.Context, actor access.Actor) (*MeRole, []string, error) {
	if actor.ProjectID == "" {
		return nil, []string{}, nil
	}
	scope, err := requestProjectScope(actor.ProjectID)
	if err != nil {
		return nil, nil, err
	}
	member, err := s.roleStore().GetMemberRoleScoped(ctx, scope, actor.ID)
	if err != nil {
		return nil, nil, internalError("failed to read the role", err)
	}
	if member == nil {
		return nil, []string{}, nil
	}
	role, err := s.roleStore().GetProjectRole(ctx, scope, member.RoleID)
	if errors.Is(err, store.ErrRoleNotFound) {
		return nil, []string{}, nil
	}
	if err != nil {
		return nil, nil, internalError("failed to read the role", err)
	}
	permissions, err := s.roleStore().GetUserPermissionsScoped(ctx, scope, actor.ID)
	if err != nil {
		return nil, nil, internalError("failed to load permissions", err)
	}
	if actor.Ceiling != nil {
		permissions = intersectScopes(permissions, actor.Ceiling)
	}
	return &MeRole{ID: role.ID, Name: role.Name}, append([]string{}, permissions...), nil
}
