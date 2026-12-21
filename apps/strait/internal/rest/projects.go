package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
	"github.com/samber/lo"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
)

// CreateProjectRequest is the request body for creating a project. Strait
// generates the project id.
type CreateProjectRequest struct {
	OrgID string `json:"organization_id" validate:"required"`
	Name  string `json:"name" validate:"required,min=2"`
	// Slug is unique among the organization's live projects. Left empty, it is
	// derived from the name.
	Slug string `json:"slug,omitempty" validate:"omitempty,max=63"`
}

// CreateProjectInput is the typed input for creating a project.
type CreateProjectInput struct {
	Body CreateProjectRequest
}

// CreateProjectOutput is the typed output for creating a project.
type CreateProjectOutput struct {
	Body *Project
}

func (s *Server) handleCreateProject(ctx context.Context, input *CreateProjectInput) (*CreateProjectOutput, error) {
	req := input.Body
	actor := accessActor(ctx)
	if err := s.admitProjectCreate(ctx, actor, req.OrgID); err != nil {
		return nil, err
	}
	if req.Slug != "" && req.Slug != store.ProjectSlug(req.Slug) {
		return nil, huma.Error400BadRequest("slug must be lower-case letters, digits, and single hyphens")
	}
	project := &domain.Project{
		OrgID: req.OrgID,
		Name:  req.Name,
		Slug:  req.Slug,
	}

	requested := *project
	revived := false
	err := s.runInTx(ctx, func(tx APIStore) error {
		// A transaction that runs again starts from what the caller asked for.
		*project = requested
		var err error
		if revived, err = projects.NewService(tx).CreateProject(ctx, project, s.projectCreateLimit(req.OrgID)); err != nil {
			return err
		}
		created := auditEntry{
			action: domain.AuditActionProjectCreated, resource: resourceProject, id: &project.ID, project: project.ID,
			details: map[string]any{fieldName: project.Name, auditOrgID: project.OrgID, fieldSlug: project.Slug, "revived": revived},
		}
		if actor.ID == "" {
			return appendEntries(ctx, s, tx, created)
		}
		granted, err := makeCreatorAdmin(ctx, tx, project.ID, actor.ID)
		if err != nil {
			return err
		}
		return appendEntries(ctx, s, tx, created, granted)
	})
	if errors.Is(err, projects.ErrNotOrgMember) {
		return nil, huma.Error400BadRequest("the actor is not a member of the organization: add its members first")
	}
	if err != nil {
		return nil, projectAPIError(err, "create")
	}
	if actor.ID != "" {
		s.invalidatePermissionCacheForUser(ctx, project.ID, actor.ID)
	}
	if revived {
		s.projectStateChanged(ctx, project.ID)
	}
	return &CreateProjectOutput{Body: newProject(project)}, nil
}

// projectCreateLimit is the check of how many projects the organization may have, or nil without one.
func (s *Server) projectCreateLimit(orgID string) func(context.Context) error {
	if s.projectLimit == nil {
		return nil
	}
	return func(ctx context.Context) error {
		if err := s.projectLimit.CheckProjectCreate(ctx, orgID); err != nil {
			return limitSeamError("project_create", err)
		}
		return nil
	}
}

// admitProjectCreate lets in the internal secret, which creates the first project, and an owner or admin of the
// organization as a signed-in person. A key belongs to a project and creates none.
func (s *Server) admitProjectCreate(ctx context.Context, actor access.Actor, orgID string) error {
	switch actor.Kind {
	case access.KindInternal:
		return nil
	case access.KindUser:
		return s.requireOrgManager(ctx, actor, orgID, domain.PermissionProjectsManage)
	case access.KindAPIKey, access.KindMachine, access.KindSSEToken, access.KindRunToken, access.KindSupport:
	}
	return huma.Error403Forbidden(projectCreateRefusal)
}

const projectCreateRefusal = "only a signed-in owner or admin of the organization creates a project"

// requireProjectCreator refuses a caller that can never create a project, before its body is read. The handler checks
// a person, because the body names the organization.
func (s *Server) requireProjectCreator(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if kind := accessActor(r.Context()).Kind; kind != access.KindInternal && kind != access.KindUser {
			respondError(w, r, http.StatusForbidden, projectCreateRefusal)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// makeCreatorAdmin gives the person who creates a project its admin role in the transaction of the project: a project
// that nobody can open must not stay behind. It returns the entry of the role.
func makeCreatorAdmin(ctx context.Context, tx APIStore, projectID, userID string) (auditEntry, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return auditEntry{}, fmt.Errorf("scope of the new project: %w", err)
	}
	roleID, err := adminRoleOf(ctx, tx, scope)
	if err != nil {
		return auditEntry{}, err
	}
	member := &domain.ProjectMemberRole{ProjectID: projectID, UserID: userID, RoleID: roleID, GrantedBy: userID}
	if err := projects.NewService(tx).AssignRole(ctx, member); err != nil {
		return auditEntry{}, fmt.Errorf("make the creator an admin: %w", err)
	}
	return auditEntry{
		action: domain.AuditActionPermissionGranted, resource: resourceRole, id: &roleID, project: projectID,
		details: map[string]any{fieldUserID: userID, fieldProjectID: projectID, "source": "project_create"},
	}, nil
}

// adminRoleOf finds the built-in admin role. A project that was deleted and is created again may hold many roles of
// its own.
func adminRoleOf(ctx context.Context, tx APIStore, scope store.ProjectScope) (string, error) {
	var after *domain.PageCursor
	for {
		roles, err := tx.ListProjectRolesScoped(ctx, scope, rolePage, after)
		if err != nil {
			return "", fmt.Errorf("find the admin role: %w", err)
		}
		for i := range roles {
			if roles[i].IsSystem && roles[i].Name == adminRoleName {
				return roles[i].ID, nil
			}
		}
		if len(roles) < rolePage {
			return "", errors.New("the project has no admin role")
		}
		last := roles[len(roles)-1]
		after = &domain.PageCursor{CreatedAt: last.CreatedAt, ID: last.ID}
	}
}

const (
	adminRoleName = "admin"
	rolePage      = 100
)

// requireProjectDelete asks for projects:manage in the project. A person who has no role in it, and acts in it, may
// be the owner of its organization instead: they could give themselves the role anyway.
func (s *Server) requireProjectDelete(next http.Handler) http.Handler {
	guarded := s.requirePermission(domain.PermissionProjectsManage)(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		actor := accessActor(ctx)
		if actor.Kind != access.KindUser || actor.ProjectID == "" || chi.URLParam(r, pathParamProjectID) != actor.ProjectID {
			guarded.ServeHTTP(w, r)
			return
		}
		scope, err := requestProjectScope(actor.ProjectID)
		if err != nil {
			writeTypedError(w, r, err)
			return
		}
		role, err := s.roleStore().GetMemberRoleScoped(ctx, scope, actor.ID)
		if err != nil {
			writeTypedError(w, r, internalError("failed to read the role", err))
			return
		}
		if role != nil {
			guarded.ServeHTTP(w, r)
			return
		}
		if err := s.organizations().CanDeleteProject(ctx, actor); err != nil {
			respondAccessError(w, r, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// projectAPIError maps a projects failure to its response. A limit seam's own
// status is kept.
func projectAPIError(err error, action string) error {
	if statusErr, ok := errors.AsType[huma.StatusError](err); ok {
		return statusErr
	}
	if errors.Is(err, projects.ErrMembersOutdated) {
		return huma.Error409Conflict("a newer change of the members was applied: read the members again and send them again")
	}
	if errors.Is(err, projects.ErrMembersReadAt) {
		return huma.Error400BadRequest("read_at is missing or more than 5 minutes in the future")
	}
	if errors.Is(err, projects.ErrSlugTaken) {
		return huma.Error409Conflict("project slug already in use in this organization")
	}
	return internalError("failed to "+action+" project", err)
}

// ListProjectsInput is the typed input for listing projects.
type ListProjectsInput struct {
	OrgID string `query:"organization_id"`
}

// ListProjectsOutput is the typed output for listing projects.
type ListProjectsOutput struct {
	Body Page[Project]
}

func (s *Server) handleListProjects(ctx context.Context, input *ListProjectsInput) (*ListProjectsOutput, error) {
	actor := accessActor(ctx)
	if err := access.CanReadOrg(actor, input.OrgID); err != nil {
		return nil, accessError(err)
	}
	if input.OrgID == "" {
		return nil, huma.Error400BadRequest("organization_id is required")
	}

	org, err := s.requestOrgScope(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	// A key whose own project has left the organization lists nothing of it, and neither does the
	// management secret when it acts in a project of another organization.
	if err := requireCallerProjectInOrg(ctx, org); err != nil {
		return nil, err
	}
	list, err := s.projectService().ListProjects(ctx, org)
	if err != nil {
		return nil, projectAPIError(err, "list")
	}

	return &ListProjectsOutput{Body: wholeList(answersOf(list, newProject))}, nil
}

// GetProjectInput is the typed input for getting a project.
type GetProjectInput struct {
	ProjectID string `path:"project_id"`
}

// GetProjectOutput is the typed output for getting a project.
type GetProjectOutput struct {
	Body *Project
}

func (s *Server) handleGetProject(ctx context.Context, input *GetProjectInput) (*GetProjectOutput, error) {
	scope, err := s.projectPathScope(ctx, access.ProjectRead, input.ProjectID)
	if err != nil {
		return nil, err
	}
	project, err := s.projectStore().GetProject(ctx, scope)
	if err != nil {
		if errors.Is(err, store.ErrProjectNotFound) {
			return nil, huma.Error404NotFound(messageProjectNotFound)
		}
		return nil, internalError("failed to get project", err)
	}

	return &GetProjectOutput{Body: newProject(project)}, nil
}

// DeleteProjectInput is the typed input for deleting a project.
type DeleteProjectInput struct {
	ProjectID string `path:"project_id"`
}

func (s *Server) handleDeleteProject(ctx context.Context, input *DeleteProjectInput) (*struct{}, error) {
	scope, err := s.projectPathScope(ctx, access.ProjectDelete, input.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.projectService().RequireWritable(ctx, scope); err != nil {
		return nil, projectAPIError(err, "delete")
	}
	err = changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		deleted := auditEntry{action: domain.AuditActionProjectDeleted, resource: resourceProject, id: &input.ProjectID, project: input.ProjectID}
		return []auditEntry{deleted}, s.projectService().DeleteProject(ctx, scope)
	})
	if err != nil {
		return nil, projectAPIError(err, "delete")
	}
	s.projectStateChanged(ctx, scope.ProjectID())

	return noBody[struct{}]()
}

// ProjectSuspensionInput names the project to suspend or resume.
type ProjectSuspensionInput struct {
	ProjectID string `path:"project_id"`
}

// ProjectSuspensionOutput is the project after the change.
type ProjectSuspensionOutput struct {
	Body *Project
}

func (s *Server) handleSuspendProject(ctx context.Context, input *ProjectSuspensionInput) (*ProjectSuspensionOutput, error) {
	return s.setProjectSuspended(ctx, input.ProjectID, true)
}

func (s *Server) handleResumeProject(ctx context.Context, input *ProjectSuspensionInput) (*ProjectSuspensionOutput, error) {
	return s.setProjectSuspended(ctx, input.ProjectID, false)
}

func (s *Server) setProjectSuspended(ctx context.Context, projectID string, suspended bool) (*ProjectSuspensionOutput, error) {
	if !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("suspension requires the internal secret")
	}
	scope, err := access.ProjectPaths{Store: s.store}.Scope(ctx, accessActor(ctx), access.ProjectSuspend, projectID)
	if errors.Is(err, access.ErrForbidden) {
		// A project outside the caller's organization reads as none.
		return nil, huma.Error404NotFound(messageProjectNotFound)
	}
	if err != nil {
		return nil, accessError(err)
	}
	action := domain.AuditActionProjectResumed
	if suspended {
		action = domain.AuditActionProjectSuspended
	}
	var project *domain.Project
	err = changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		var err error
		project, err = s.projectService().SetSuspended(ctx, scope, suspended)
		return []auditEntry{{action: action, resource: resourceProject, id: &projectID, project: scope.ProjectID()}}, err
	})
	if err != nil {
		return nil, projectAPIError(err, "suspend")
	}
	s.projectStateChanged(ctx, project.ID) //nolint:nilaway // A change that returns no error ran its function, which sets it.
	return &ProjectSuspensionOutput{Body: newProject(project)}, nil
}

// OrgMemberInput names a user of an organization.
type OrgMemberInput struct {
	OrgID  string `path:"organization_id"`
	UserID string `path:"user_id"`
	Body   OrgMembersRead
}

// AddOrgMemberInput names a user of an organization and their role in it.
type AddOrgMemberInput struct {
	OrgID  string `path:"organization_id"`
	UserID string `path:"user_id"`
	Body   addOrgMemberRequest
}

type AddOrgMemberOutput struct{ Body OrganizationMember }

// OrganizationMember is a person in an organization.
type OrganizationMember struct {
	OrganizationID string `json:"organization_id"`
	UserID         string `json:"user_id"`
	Role           string `json:"role" enum:"owner,admin,member"`
}

// OrgMembersRead is when the caller read its own member list. It is exported so the OpenAPI schema of a body that
// embeds it has read_at.
type OrgMembersRead struct {
	ReadAt time.Time `json:"read_at" doc:"When the caller read its own member list, by the clock of its own database. A change that is older than one applied before is refused with 409: read the list again and send it again. At most 5 minutes in the future"`
}

type addOrgMemberRequest struct {
	OrgMembersRead

	Role string `json:"role,omitempty" doc:"owner, admin, or member (the default). A comma separated list counts as its highest role."`
}

func (s *Server) handleAddOrgMember(ctx context.Context, input *AddOrgMemberInput) (*AddOrgMemberOutput, error) {
	org, err := s.orgMemberScope(ctx, input.OrgID, input.UserID)
	if err != nil {
		return nil, err
	}
	role, err := domain.ParseOrgRole(input.Body.Role)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	err = changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		return orgGrantEntries(org, input.UserID, role), s.projectService().AddMember(ctx, org, input.UserID, role, input.Body.ReadAt)
	})
	if err != nil {
		return nil, projectAPIError(err, "add a member to")
	}
	return &AddOrgMemberOutput{Body: OrganizationMember{OrganizationID: org.OrgID(), UserID: input.UserID, Role: string(role)}}, nil
}

// orgGrantEntries name an organization membership in every project of the organization, so the chain of each project
// has the change.
func orgGrantEntries(org store.OrgScope, userID string, role domain.OrgRole) []auditEntry {
	return lo.Map(org.ProjectIDs(), func(projectID string, _ int) auditEntry {
		return auditEntry{action: domain.AuditActionPermissionGranted, resource: resourceRole, id: new(string), project: projectID, details: map[string]any{
			fieldUserID:    userID,
			fieldProjectID: projectID,
			auditOrgID:     org.OrgID(),
			"org_role":     string(role),
			"source":       "org_membership",
		}}
	})
}

func (s *Server) handleRemoveOrgMember(ctx context.Context, input *OrgMemberInput) (*struct{}, error) {
	org, err := s.orgMemberScope(ctx, input.OrgID, input.UserID)
	if err != nil {
		return nil, err
	}
	err = changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		return orgRemovalEntries(org, input.UserID), s.projectService().RemoveMember(ctx, org, input.UserID, input.Body.ReadAt)
	})
	if err != nil {
		return nil, projectAPIError(err, "remove a member from")
	}
	forgetOrgMember(ctx, s, org, input.UserID)
	return noBody[struct{}]()
}

// orgRemovalEntries name the loss of a membership in each project of the organization.
func orgRemovalEntries(org store.OrgScope, userID string) []auditEntry {
	return lo.Map(org.ProjectIDs(), func(projectID string, _ int) auditEntry {
		return auditEntry{action: domain.AuditActionPermissionRevoked, resource: resourceRole, id: new(string), project: projectID, details: map[string]any{
			fieldUserID:    userID,
			fieldProjectID: projectID,
		}}
	})
}

// forgetOrgMember drops the cached permissions of a removed member.
func forgetOrgMember(ctx context.Context, s *Server, org store.OrgScope, userID string) {
	for _, projectID := range org.ProjectIDs() {
		s.invalidatePermissionCacheForUser(ctx, projectID, userID)
	}
}

// SyncOrgMembersInput is the full member list of one organization.
type SyncOrgMembersInput struct {
	OrgID string `path:"organization_id"`
	Body  syncOrgMembersRequest
}

type syncOrgMembersRequest struct {
	OrgMembersRead

	Members []orgMemberEntry `json:"members" validate:"required,min=1,max=10000,dive"`
}

type orgMemberEntry struct {
	UserID string `json:"user_id" validate:"required,max=255"`
	Role   string `json:"role,omitempty" doc:"owner, admin, or member (the default)."`
}

type SyncOrgMembersOutput struct {
	Body orgMemberSyncResult
}

type orgMemberSyncResult struct {
	Members int `json:"members"`
	Removed int `json:"removed"`
}

func (s *Server) handleSyncOrgMembers(ctx context.Context, input *SyncOrgMembersInput) (*SyncOrgMembersOutput, error) {
	if !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("organization membership requires the internal secret")
	}
	members, err := orgMemberList(input.Body.Members)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	org, err := s.requestOrgScope(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := requireCallerProjectInOrg(ctx, org); err != nil {
		return nil, err
	}
	var removed []string
	err = changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		var err error
		if removed, err = s.projectService().SyncMembers(ctx, org, members, input.Body.ReadAt); err != nil {
			return nil, err
		}
		var entries []auditEntry
		for _, userID := range removed {
			entries = append(entries, orgRemovalEntries(org, userID)...)
		}
		for _, member := range members {
			entries = append(entries, orgGrantEntries(org, member.UserID, member.Role)...)
		}
		return entries, nil
	})
	if err != nil {
		return nil, projectAPIError(err, "sync the members of")
	}
	for _, userID := range removed {
		forgetOrgMember(ctx, s, org, userID)
	}
	return &SyncOrgMembersOutput{Body: orgMemberSyncResult{Members: len(members), Removed: len(removed)}}, nil
}

// orgMemberList reads a full member list. An organization always has an owner,
// so a list without one is a mistake that would remove the others.
func orgMemberList(entries []orgMemberEntry) ([]domain.OrgMember, error) {
	members := make([]domain.OrgMember, 0, len(entries))
	seen := make(map[string]bool, len(entries))
	owners := 0
	for _, entry := range entries {
		if entry.UserID == "" || seen[entry.UserID] {
			return nil, fmt.Errorf("user_id %q is empty or listed twice", entry.UserID)
		}
		seen[entry.UserID] = true
		role, err := domain.ParseOrgRole(entry.Role)
		if err != nil {
			return nil, err
		}
		if role == domain.OrgRoleOwner {
			owners++
		}
		members = append(members, domain.OrgMember{UserID: entry.UserID, Role: role})
	}
	if owners == 0 {
		return nil, errors.New("the list must name at least one owner")
	}
	return members, nil
}

// orgMemberScope admits only the internal secret: membership is decided by the
// sign-in service, never by a project's key.
func (s *Server) orgMemberScope(ctx context.Context, orgID, userID string) (store.OrgScope, error) {
	if !isInternalCaller(ctx) {
		return store.OrgScope{}, huma.Error403Forbidden("organization membership requires the internal secret")
	}
	if orgID == "" || userID == "" {
		return store.OrgScope{}, huma.Error400BadRequest("org id and user id are required")
	}
	org, err := s.requestOrgScope(ctx, orgID)
	if err != nil {
		return store.OrgScope{}, err
	}
	if err := requireCallerProjectInOrg(ctx, org); err != nil {
		return store.OrgScope{}, err
	}
	return org, nil
}

// requireInternalProjectInOrg is requireCallerProjectInOrg for a route that does not resolve
// the organization itself. Only an internal request, which carries no scopes, and that names a
// project is checked; every other caller is held to its organization by the route's own rule.
func (s *Server) requireInternalProjectInOrg(ctx context.Context, orgID string) error {
	if !isInternalCaller(ctx) || scopesFromContext(ctx) != nil || projectIDFromContext(ctx) == "" {
		return nil
	}
	org, err := s.requestOrgScope(ctx, orgID)
	if err != nil {
		return err
	}
	return requireCallerProjectInOrg(ctx, org)
}

// requireCallerProjectInOrg refuses a request that names a project outside the
// organization it reads or changes. A request that names no project is the
// platform acting on any organization.
func requireCallerProjectInOrg(ctx context.Context, org store.OrgScope) error {
	if caller := projectIDFromContext(ctx); caller != "" && !slices.Contains(org.ProjectIDs(), caller) {
		return huma.Error404NotFound("organization not found")
	}
	return nil
}
