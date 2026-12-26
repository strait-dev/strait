package rest

import (
	"context"
	"net/http"
	"strings"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
)

// Permission is what a caller needs for an operation. The zero value is not a permission: an operation that needs
// none says why with NoPermission.
type Permission struct {
	scopes []string
	// any is true when one of the scopes is enough.
	any bool
	// secret is true when only the internal secret is let in.
	secret bool
	// also names who is let in without the scopes.
	also string
	// none is why the operation needs no permission.
	none string
	// guard refuses a caller without the permission before the handler runs. Nil leaves that to the handler.
	guard func(*Server) func(http.Handler) http.Handler
}

// ownerOrAdmin is who manages an organization, and needs no scope in a project for it.
const ownerOrAdmin = "for a person, the role of owner or admin in the organization"

// Needs is one scope of the caller's role or key.
func Needs(scope string) Permission {
	return Permission{scopes: []string{scope}, guard: func(s *Server) func(http.Handler) http.Handler {
		return s.requirePermission(scope)
	}}
}

// NeedsAny is at least one of the scopes.
func NeedsAny(scopes ...string) Permission {
	return Permission{scopes: scopes, any: true, guard: func(s *Server) func(http.Handler) http.Handler {
		return s.requireAnyPermission(scopes...)
	}}
}

// NeedsInHandler is a scope that the handler checks itself.
func NeedsInHandler(scope string) Permission { return Permission{scopes: []string{scope}} }

// NeedsForOrg is a scope, or for a person the role in the organization, which the handler checks.
func NeedsForOrg(scope string) Permission {
	return Permission{
		scopes: []string{scope}, also: ownerOrAdmin,
		guard: func(s *Server) func(http.Handler) http.Handler { return s.requireOrgBudget(scope) },
	}
}

// NoPermission is for an operation that any caller of its plane may use. The reason is part of the API docs.
func NoPermission(reason string) Permission { return Permission{none: reason} }

var (
	// NeedsInternalSecret lets in only a caller with the internal secret.
	NeedsInternalSecret = Permission{secret: true, guard: func(s *Server) func(http.Handler) http.Handler {
		return s.requireInternalSecretMiddleware
	}}
	// NeedsProjectCreate lets in the internal secret and a person, whose role in the organization the handler checks.
	NeedsProjectCreate = Permission{
		scopes: []string{domain.PermissionProjectsManage}, also: ownerOrAdmin,
		guard: func(s *Server) func(http.Handler) http.Handler { return s.requireProjectCreator },
	}
	// NeedsProjectDelete lets the owner of the organization in when they have no role in the project.
	NeedsProjectDelete = Permission{
		scopes: []string{domain.PermissionProjectsManage}, also: "for a person without a role in the project, the role of owner in the organization",
		guard: func(s *Server) func(http.Handler) http.Handler { return s.requireProjectDelete },
	}
	// NeedsHoldApproval lets a person in by their organization role too, for a budget of the organization.
	NeedsHoldApproval = Permission{
		scopes: []string{domain.PermissionUsageWrite}, also: ownerOrAdmin,
		guard: func(s *Server) func(http.Handler) http.Handler { return s.requireHoldApproval },
	}
	// NeedsAPIKeyList lets a person list the keys of an organization by their role in it.
	NeedsAPIKeyList = Permission{
		scopes: []string{domain.PermissionAPIKeysManage}, also: ownerOrAdmin,
		guard: func(s *Server) func(http.Handler) http.Handler { return s.requireAPIKeyList },
	}
)

// String names the permission as the logs and tests do.
func (p Permission) String() string {
	var text string
	switch {
	case p.secret:
		return "internal secret"
	case p.none != "":
		return "none: " + p.none
	case p.any:
		text = strings.Join(p.scopes, " or ")
	default:
		text = strings.Join(p.scopes, " and ")
	}
	if p.also != "" {
		text += ", or " + p.also
	}
	if p.guard == nil && text != "" {
		text += " (in the handler)"
	}
	return text
}

func (p Permission) set() bool { return len(p.scopes) > 0 || p.secret || p.none != "" }

// permissionDoc is the x-strait-permission of an operation in the OpenAPI file.
type permissionDoc struct {
	All            []string `json:"all,omitempty"`
	Any            []string `json:"any,omitempty"`
	Or             string   `json:"or,omitempty"`
	InternalSecret bool     `json:"internal_secret,omitempty"`
	None           string   `json:"none,omitempty"`
}

func (p Permission) document() permissionDoc {
	doc := permissionDoc{Or: p.also, InternalSecret: p.secret, None: p.none}
	if p.any {
		doc.Any = p.scopes
	} else {
		doc.All = p.scopes
	}
	return doc
}

// sentence is the permission in the description of an operation.
func (p Permission) sentence() string {
	if p.secret {
		return "Permission: the internal secret."
	}
	if p.none != "" {
		return "Permission: none. " + p.none
	}
	joint := " and "
	if p.any {
		joint = " or "
	}
	text := "Permission: `" + strings.Join(p.scopes, "`"+joint+"`") + "`"
	if p.also != "" {
		text += ", or " + p.also
	}
	return text + "."
}

// triggerPermissions is the permission to start what each kind of run executes.
var triggerPermissions = map[domain.RunKind]string{
	domain.RunKindJob:      domain.PermissionJobsTrigger,
	domain.RunKindPipeline: domain.PermissionPipelinesTrigger,
	domain.RunKindWorkflow: domain.PermissionWorkflowsTrigger,
}

// requireTrigger asks for the permission to start one job, pipeline or workflow. What starts one later, such as an
// event trigger, asks for it when it is made, because nothing checks the sender of the event for it then.
func (s *Server) requireTrigger(ctx context.Context, kind domain.RunKind, targetID string) error {
	permission, ok := triggerPermissions[kind]
	if !ok {
		return huma.Error400BadRequest("a target is a job, a pipeline or a workflow")
	}
	err := s.authorizeContext(ctx, requestPermissions{s: s, fresh: true}, permission, access.Resource{Type: string(kind), ID: targetID})
	if err != nil {
		return accessError(err)
	}
	return nil
}

// requireLaterStart asks for what starting a target now asks for, for a caller who makes or changes what starts it
// later with nobody asked: the permission, and an environment that covers all the target runs. A target outside the
// environment is as missing as one that does not exist.
func requireLaterStart(ctx context.Context, s *Server, kind domain.RunKind, targetID, missing string) error {
	if err := s.requireTrigger(ctx, kind, targetID); err != nil {
		return err
	}
	if environmentIDFromContext(ctx) == "" {
		return nil
	}
	reached, err := s.targetInEnvironment(ctx, string(kind), targetID)
	if err != nil {
		return accessError(err)
	}
	if !reached {
		return huma.Error404NotFound(missing)
	}
	return nil
}
