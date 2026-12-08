package api

import (
	"context"
	"net/http"

	"strait/internal/access"
	"strait/internal/projects"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
)

// Store scopes are built here, from what authentication put on the request or
// from an id the handler has already checked against it. A request never gets a
// store.SystemScope.

// requestProjectScope is the project-wide scope of projectID. An internal
// caller that named no project gets a 400: a tenant row is never read without
// its project.
func requestProjectScope(projectID string) (store.ProjectScope, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return store.ProjectScope{}, huma.Error400BadRequest("project context is required: send X-Project-Id")
	}
	return scope, nil
}

// requireProjectContext refuses a request to a project route that names no
// project, which only an internal caller can send. The routes below it read
// and write tenant rows, none of which is reachable without a project. A server
// built without a transaction pool runs over a mock store, which takes no scope,
// so it does not check.
func (s *Server) requireProjectContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.txPool != nil && projectIDFromContext(r.Context()) == "" {
			respondError(w, r, http.StatusBadRequest, "project context is required: send X-Project-Id")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requestTenantScope is the caller's project, narrowed to the one environment
// an environment-bound key may touch.
func requestTenantScope(ctx context.Context) (store.TenantScope, error) {
	projectID := projectIDFromContext(ctx)
	environmentID := environmentIDFromContext(ctx)
	if environmentID == "" {
		return requestProjectScope(projectID)
	}
	scope, err := store.NewScope(projectID, environmentID)
	if err != nil {
		return nil, huma.Error400BadRequest("project context is required: send X-Project-Id")
	}
	return scope, nil
}

// requestScopeIn is projectID, narrowed to the one environment an
// environment-bound key may touch. The handler has already checked projectID
// against the caller.
func requestScopeIn(ctx context.Context, projectID string) (store.TenantScope, error) {
	environmentID := environmentIDFromContext(ctx)
	if environmentID == "" {
		return requestProjectScope(projectID)
	}
	scope, err := store.NewScope(projectID, environmentID)
	if err != nil {
		return nil, huma.Error400BadRequest("project context is required: send X-Project-Id")
	}
	return scope, nil
}

// projectService is the projects module over the server's store.
func (s *Server) projectService() projects.Service {
	return projects.NewService(s.store)
}

// organizations is the access module's organization rules over the server's
// store.
func (s *Server) organizations() access.Organizations {
	return access.Organizations{Store: s.store}
}

// requestOrgScope loads the projects of an organization the handler has already
// checked the caller may read.
func (s *Server) requestOrgScope(ctx context.Context, orgID string) (store.OrgScope, error) {
	scope, err := s.organizations().Scope(ctx, orgID)
	if err != nil {
		return store.OrgScope{}, huma.Error500InternalServerError("failed to resolve organization")
	}
	return scope, nil
}
