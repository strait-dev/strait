package rest

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The store of the access area: API keys, CLI sign-in, OIDC mappings, sessions,
// membership, roles, policies and organization-wide reads.

// APIKeyStore is what the API key handlers and key authentication need.
type APIKeyStore interface {
	CreateAPIKey(ctx context.Context, key *domain.APIKey) error
	ListAPIKeysByProjectScoped(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.APIKey, error)
	ListAPIKeysByOrg(ctx context.Context, orgID string, limit int, cursor *domain.PageCursor) ([]domain.APIKey, error)
	RevokeAPIKey(ctx context.Context, scope store.ProjectScope, id string) error
	GetAPIKeyByHash(ctx context.Context, keyHash string) (*domain.APIKey, error)
	GetAPIKeyByID(ctx context.Context, scope store.ProjectScope, id string) (*domain.APIKey, error)
	MarkAPIKeyRotated(ctx context.Context, oldKeyID, newKeyID string, graceExpiresAt time.Time) error
	CreateRotatedAPIKeyScoped(ctx context.Context, scope store.ProjectScope, oldKeyID string, newKey *domain.APIKey, graceExpiresAt time.Time) error
	TouchAPIKeyLastUsed(ctx context.Context, id string) error
	ListAPIKeysExpiringSoon(ctx context.Context, projectID string, withinDays int) ([]domain.APIKey, error)
}

// SupportGrantStore is what the support grant handlers and the support reader of debug bundles need.
type SupportGrantStore interface {
	CreateSupportGrant(ctx context.Context, scope store.ProjectScope, grant *domain.SupportGrant, lifetime time.Duration) error
	ListSupportGrants(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.SupportGrant, error)
	RevokeSupportGrant(ctx context.Context, scope store.ProjectScope, id string) error
	GetOpenSupportGrantByHash(ctx context.Context, keyHash string) (*domain.SupportGrant, error)
	RecordSupportRead(ctx context.Context, scope store.ProjectScope, grantID string, entry domain.AuditEvent) error
}

// DeviceCodeStore is what the CLI sign-in handlers need.
type DeviceCodeStore interface {
	CreateDeviceCode(ctx context.Context, deviceCode, userCode, projectID string, scopes []string, expiresAt time.Time) error
	GetDeviceCodeByDeviceCode(ctx context.Context, deviceCode string) (*store.DeviceCodeRow, error)
	GetDeviceCodeByUserCode(ctx context.Context, userCode string) (*store.DeviceCodeRow, error)
	ApproveDeviceCode(ctx context.Context, deviceCode, apiKeyID, rawAPIKey, projectID string, scopes []string) error
	ApproveDeviceCodeByUserCode(ctx context.Context, userCode, apiKeyID, rawAPIKey, projectID string, scopes []string) error
	ExchangeDeviceCode(ctx context.Context, deviceCode string) (string, error)
	CleanupExpiredDeviceCodes(ctx context.Context) (int64, error)
}

// OIDCMappingStore is what the OIDC claim mapping handlers need.
type OIDCMappingStore interface {
	CreateOIDCClaimMapping(ctx context.Context, scope store.ProjectScope, mapping *domain.OIDCClaimMapping) error
	ListOIDCClaimMappings(ctx context.Context, scope store.ProjectScope) ([]domain.OIDCClaimMapping, error)
	DeleteOIDCClaimMapping(ctx context.Context, scope store.ProjectScope, id string) error
}

// SessionStore is what session authentication and revocation need.
type SessionStore interface {
	IsSessionRevoked(ctx context.Context, sessionID string) (bool, error)
	RevokeSessions(ctx context.Context, sessionIDs []string, until time.Time) error
}

// MembershipStore answers what a user is in an organization.
type MembershipStore interface {
	HasOrgMembershipRecord(ctx context.Context, scope store.ProjectScope, userID string) (bool, error)
	GetOrgRole(ctx context.Context, org store.OrgScope, userID string) (domain.OrgRole, error)
}

// RoleStore is what the role and member handlers need, and where a member's
// permissions are read.
type RoleStore interface {
	GetUserPermissionsScoped(ctx context.Context, scope store.ProjectScope, userID string) ([]string, error)
	UserHasProjectAccess(ctx context.Context, userID, projectID string) (bool, error)
	CreateProjectRole(ctx context.Context, role *domain.ProjectRole) error
	GetProjectRole(ctx context.Context, scope store.ProjectScope, id string) (*domain.ProjectRole, error)
	UpdateProjectRole(ctx context.Context, scope store.ProjectScope, role *domain.ProjectRole) error
	ListProjectRolesScoped(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.ProjectRole, error)
	DeleteProjectRole(ctx context.Context, scope store.ProjectScope, id string) error
	AssignMemberRole(ctx context.Context, m *domain.ProjectMemberRole) error
	GetMemberRoleScoped(ctx context.Context, scope store.ProjectScope, userID string) (*domain.ProjectMemberRole, error)
	RemoveMemberRole(ctx context.Context, projectID, userID string) error
	ListProjectMembersScoped(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.ProjectMemberRole, error)
	ListMemberUserIDsByRolesScoped(ctx context.Context, scope store.ProjectScope, roleIDs []string) ([]string, error)
	SeedProjectSystemRoles(ctx context.Context, projectID string) error
	LockProjectAdmins(ctx context.Context, scope store.ProjectScope) ([]string, error)
}

// PolicyStore is what the resource and tag policy handlers need.
type PolicyStore interface {
	CreateResourcePolicy(ctx context.Context, p *domain.ResourcePolicy) error
	GetResourcePoliciesScoped(ctx context.Context, scope store.ProjectScope, resourceType, resourceID, userID string) ([]string, error)
	DeleteResourcePolicy(ctx context.Context, projectID, id string) (deletedProjectID, userID string, err error)
	ListResourcePoliciesScoped(ctx context.Context, scope store.ProjectScope, resourceType, resourceID string, limit int, cursor *domain.PageCursor) ([]domain.ResourcePolicy, error)
	CreateTagPolicy(ctx context.Context, p *domain.TagPolicy) error
	ListTagPoliciesScoped(ctx context.Context, scope store.ProjectScope, resourceType, userID string, limit int, cursor *domain.PageCursor) ([]domain.TagPolicy, error)
	DeleteTagPolicy(ctx context.Context, projectID, id string) (deletedProjectID, userID string, err error)
	GetTagPolicyActionsScoped(ctx context.Context, scope store.ProjectScope, resourceType, userID string, tags map[string]string) ([]string, error)
}

// OrgReadStore is what the organization-wide list handlers need.
type OrgReadStore interface {
	ListRunsByOrg(ctx context.Context, org store.OrgScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	ListJobsByOrg(ctx context.Context, org store.OrgScope, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
}

// ResourceCountStore counts what a project or organization holds.
type ResourceCountStore interface {
	CountCronJobsByOrg(ctx context.Context, orgID string) (int, error)
	CountEnvironmentsByProject(ctx context.Context, projectID string) (int, error)
	CountEnvironmentsByOrg(ctx context.Context, orgID string) (int, error)
	CountWebhookSubscriptionsByProject(ctx context.Context, projectID string) (int, error)
	CountWebhookSubscriptionsByOrg(ctx context.Context, orgID string) (int, error)
	CountLogDrainsByOrg(ctx context.Context, orgID string) (int, error)
	CountNotificationChannelsByProject(ctx context.Context, projectID string) (int, error)
}

var (
	_ APIKeyStore        = (*store.Queries)(nil)
	_ SupportGrantStore  = (*store.Queries)(nil)
	_ DeviceCodeStore    = (*store.Queries)(nil)
	_ OIDCMappingStore   = (*store.Queries)(nil)
	_ SessionStore       = (*store.Queries)(nil)
	_ MembershipStore    = (*store.Queries)(nil)
	_ RoleStore          = (*store.Queries)(nil)
	_ PolicyStore        = (*store.Queries)(nil)
	_ OrgReadStore       = (*store.Queries)(nil)
	_ ResourceCountStore = (*store.Queries)(nil)
)

func (s *Server) apiKeyStore() APIKeyStore { return s.store }

func (s *Server) supportGrantStore() SupportGrantStore { return s.store }

func (s *Server) deviceCodeStore() DeviceCodeStore { return s.store }

func (s *Server) oidcMappingStore() OIDCMappingStore { return s.store }

func (s *Server) sessionStore() SessionStore { return s.store }

func (s *Server) roleStore() RoleStore { return s.store }

func (s *Server) policyStore() PolicyStore { return s.store }

func (s *Server) orgReadStore() OrgReadStore { return s.store }
