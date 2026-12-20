package rest

import (
	"context"
	"net/http"
	"strings"

	"strait/internal/store"
)

// databaseScope returns the request context with what the caller's statements
// may reach outside the request transaction: the caller's one project; every
// project for the internal secret naming none, and for an organization route of
// a caller that names none; otherwise no tenant row at all. The routes check
// what the caller may do; this only bounds what the database will show them.
func databaseScope(r *http.Request) context.Context {
	ctx := r.Context()
	if projectID := projectIDFromContext(ctx); projectID != "" {
		return store.ProjectScopedContext(ctx, projectID)
	}
	if isInternalCaller(ctx) {
		return store.PlatformContext(ctx, store.PlatformOperator)
	}
	if strings.HasPrefix(r.URL.Path, organizationPrefix+"/") || isOrganizationRoute(r) {
		return store.PlatformContext(ctx, store.PlatformOrganization)
	}
	return ctx
}
