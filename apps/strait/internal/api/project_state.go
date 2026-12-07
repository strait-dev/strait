package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
)

// refuseUnwritableProject refuses a change in a suspended or deleted project.
// Reads and exports pass, and so do the requests that stop work or take access
// away.
func (s *Server) refuseUnwritableProject(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		projectID := projectIDFromContext(r.Context())
		if projectID == "" || allowedWhileSuspended(r) {
			next.ServeHTTP(w, r)
			return
		}
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			next.ServeHTTP(w, r)
			return
		}
		err = s.requireWritableProject(r.Context(), scope)
		var invalidID *domain.InvalidIDError
		switch {
		case err == nil, errors.As(err, &invalidID):
			// A malformed id is refused by the handler, which names it.
			next.ServeHTTP(w, r)
		case errors.Is(err, projects.ErrProjectSuspended):
			respondError(w, r, http.StatusForbidden, "project is suspended")
		case errors.Is(err, projects.ErrProjectNotFound):
			respondError(w, r, http.StatusNotFound, "project not found")
		default:
			slog.Error("failed to check project state", "project_id", projectID, "error", err)
			respondError(w, r, http.StatusInternalServerError, "failed to check project state")
		}
	})
}

// requireRunTargetAllowed is requireNewRunAllowed for a request that starts a
// run of job in projectID. A caller bound to that project has had it checked by
// refuseUnwritableProject.
func (s *Server) requireRunTargetAllowed(ctx context.Context, projectID string, job *domain.Job) error {
	if !job.EnvironmentArchived() && projectIDFromContext(ctx) == projectID {
		return nil
	}
	return s.requireNewRunAllowed(ctx, projectID, job)
}

// requireNewRunAllowed refuses a new run in a suspended or deleted project or
// in an archived environment. The paths that do not pass
// refuseUnwritableProject call it: run tokens, inbound events, and the internal
// secret with no project.
func (s *Server) requireNewRunAllowed(ctx context.Context, projectID string, job *domain.Job) error {
	if job.EnvironmentArchived() {
		return huma.Error409Conflict("environment is archived")
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return huma.Error404NotFound("job not found")
	}
	err = s.requireWritableProject(ctx, scope)
	var invalidID *domain.InvalidIDError
	switch {
	case err == nil, errors.As(err, &invalidID):
		return nil
	case errors.Is(err, projects.ErrProjectSuspended):
		return huma.Error403Forbidden("project is suspended")
	case errors.Is(err, projects.ErrProjectNotFound):
		return huma.Error404NotFound("project not found")
	default:
		slog.Error("failed to check project state", "project_id", projectID, "error", err)
		return huma.Error500InternalServerError("failed to check project state")
	}
}

// requireWritableProject is the gate's form of projects.Service.RequireWritable,
// answered from this node's cache of project states. Handlers that change the
// project itself ask the database through the service.
func (s *Server) requireWritableProject(ctx context.Context, scope store.ProjectScope) error {
	if s.projectStates == nil {
		return s.projectService().RequireWritable(ctx, scope)
	}
	state, err := s.projectStates.get(ctx, scope)
	if err != nil {
		return fmt.Errorf("read project state: %w", err)
	}
	return projects.CheckWritable(state)
}

func allowedWhileSuspended(r *http.Request) bool {
	if isReadMethod(r.Method) {
		return true
	}
	path := strings.TrimSuffix(r.URL.Path, "/")
	// The suspension route itself admits only the internal secret.
	if strings.HasSuffix(path, "/suspension") {
		return true
	}
	switch r.Method {
	case http.MethodPost:
		return slices.Contains(projectStopWorkPosts, path)
	case http.MethodDelete:
		return slices.ContainsFunc(projectStopWorkDeletes, func(prefix string) bool {
			id, ok := strings.CutPrefix(path, prefix)
			return ok && !strings.Contains(id, "/")
		})
	}
	return false
}

var (
	projectStopWorkPosts = []string{
		"/v1/runs/bulk-cancel",
		"/v1/runs/bulk-cancel-all",
		"/v1/workflow-runs/bulk-cancel",
	}
	// Each prefix takes one id: cancel a run, revoke a key, remove a member.
	projectStopWorkDeletes = []string{
		"/v1/runs/",
		"/v1/workflow-runs/",
		"/v1/api-keys/",
		"/v1/members/",
	}
)
