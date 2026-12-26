package access

import (
	"context"
	"slices"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
)

// MachineMappingStore reads a project's claim mappings and who its
// organization knows as a person.
type MachineMappingStore interface {
	ListOIDCClaimMappings(ctx context.Context, scope store.ProjectScope) ([]domain.OIDCClaimMapping, error)
	HasOrgMembershipRecord(ctx context.Context, scope store.ProjectScope, userID string) (bool, error)
}

var _ MachineMappingStore = (*store.Queries)(nil)

// MachineToken is what a verified OIDC token says about its bearer.
type MachineToken struct {
	Subject string
	Claims  map[string]any
	// Scopes is the token's own scope claim. nil means the token carries none;
	// an empty list allows nothing.
	Scopes []string
}

// MachineClaimAllowed reports whether a mapping may name the claim. Claims every
// token of the issuer carries would let all of them in.
func MachineClaimAllowed(name string) bool {
	switch name {
	case "", "iss", "aud", "exp", "iat", "nbf", "jti", "scope":
		return false
	}
	return true
}

// MachineScopeAllowed reports whether a machine token may ever hold the scope.
// Managing keys and roles stays with people and API keys, and so does the audit log, which rbac:manage opened before it
// had a permission of its own.
func MachineScopeAllowed(scope string) bool {
	switch scope {
	case domain.PermissionAll, domain.PermissionAPIKeysManage, domain.PermissionRBACManage, domain.PermissionAuditRead:
		return false
	}
	return true
}

// MappingScopes is what one mapping gives a token: the mapping's scopes that its
// role holds, or everything the role holds when the mapping lists none.
func MappingScopes(mapping domain.OIDCClaimMapping) []string {
	candidates := mapping.Scopes
	if len(candidates) == 0 {
		candidates = domain.Permissions()
	}
	var granted []string
	for _, scope := range candidates {
		if MachineScopeAllowed(scope) && domain.HasScope(mapping.RolePermissions, scope) {
			granted = append(granted, scope)
		}
	}
	slices.Sort(granted)
	return slices.Compact(granted)
}

// AuthenticateMachine admits a verified token that holds no project role. It
// gets the scopes of every mapping of the project its claims match, never more
// than its own scope claim allows. A token that matches none is refused, and so
// is one whose subject is or was a member of the project's organization:
// mappings admit machines only.
func AuthenticateMachine(ctx context.Context, mappings MachineMappingStore, token MachineToken, projectID string) (Actor, error) {
	refused := deny(ErrForbidden, "no access to project")
	if token.Subject == "" || uuid.Validate(projectID) != nil {
		return Actor{}, refused
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return Actor{}, refused
	}
	// Resolve mappings under the project being authenticated so forced RLS can
	// see them before serveAuthenticated applies the final request scope.
	ctx = store.ProjectScopedContext(ctx, projectID)
	configured, err := mappings.ListOIDCClaimMappings(ctx, scope)
	if err != nil {
		return Actor{}, denyCause(ErrUnavailable, "unable to verify project access", err)
	}
	scopes := mappedScopes(configured, token, projectID)
	if len(scopes) == 0 {
		return Actor{}, refused
	}
	person, err := mappings.HasOrgMembershipRecord(ctx, scope, token.Subject)
	if err != nil {
		return Actor{}, denyCause(ErrUnavailable, "unable to verify project access", err)
	}
	if person {
		return Actor{}, refused
	}
	return Actor{Kind: KindMachine, ID: "oidc:" + token.Subject, ProjectID: projectID, Scopes: scopes}, nil
}

// mappedScopes is the sorted set of scopes the project's claim mappings give the
// token, within the scopes the token itself is limited to.
func mappedScopes(configured []domain.OIDCClaimMapping, token MachineToken, projectID string) []string {
	var scopes []string
	for i := range configured {
		mapping := &configured[i]
		if mapping.ProjectID != projectID || !claimHolds(token.Claims, mapping.ClaimName, mapping.ClaimValue) {
			continue
		}
		for _, granted := range MappingScopes(*mapping) {
			if token.Scopes == nil || domain.HasScope(token.Scopes, granted) {
				scopes = append(scopes, granted)
			}
		}
	}
	slices.Sort(scopes)
	return slices.Compact(scopes)
}

// claimHolds compares strings only: a number or a boolean matches no mapping.
func claimHolds(claims map[string]any, name, value string) bool {
	if !MachineClaimAllowed(name) || value == "" {
		return false
	}
	switch claim := claims[name].(type) {
	case string:
		return claim == value
	case []any:
		return slices.ContainsFunc(claim, func(entry any) bool { return entry == value })
	}
	return false
}
