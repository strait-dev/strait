package rest

import (
	"context"
	"sync/atomic"

	"strait/internal/domain"
)

const actorTypeUser = "user"

// auditRequestContext carries the forensic metadata of a request in one context
// node instead of one context.WithValue node per field. Value answers the same
// keys and falls back to the parent for a key this request did not set. The
// request-scoped flags let later middleware reuse this node instead of adding
// another context value or a copy of the request.
type auditRequestContext struct {
	context.Context //nolint:containedctx // The type is itself a context that wraps one.

	remoteIP  string
	userAgent string
	requestID string
	traceID   string

	requestAudited    atomic.Bool
	sentryHTTPApplied atomic.Bool
}

func (c *auditRequestContext) Value(key any) any {
	if k, ok := key.(contextKey); ok {
		switch k { //nolint:exhaustive // the switch answers only the keys this node owns
		case ctxRemoteIPKey:
			if c.remoteIP != "" {
				return c.remoteIP
			}
		case ctxUserAgentKey:
			if c.userAgent != "" {
				return c.userAgent
			}
		case ctxRequestIDKey:
			if c.requestID != "" {
				return c.requestID
			}
		case ctxTraceIDKey:
			if c.traceID != "" {
				return c.traceID
			}
		case ctxAuditRequestStateKey:
			return c
		}
	}
	return c.Context.Value(key)
}

// auditRequestState returns the request's mutable audit state, if the audit
// context node is on the chain.
func auditRequestState(ctx context.Context) *auditRequestContext {
	state, _ := ctx.Value(ctxAuditRequestStateKey).(*auditRequestContext)
	return state
}

// actorGrant holds the identity and grant values an authenticated caller puts
// on a context node. It answers only the keys it set, so absent values fall
// through to the parent context as the separate context.WithValue calls did.
type actorGrant struct {
	actorID               string
	actorType             string
	projectID             string
	orgID                 string
	environmentID         string
	sessionID             string
	scopes                []string
	hasScopes             bool
	oidcScopeClaimPresent bool
}

//nolint:cyclop,gocyclo // one branch per context key
func (g *actorGrant) value(key contextKey) (any, bool) {
	switch key { //nolint:exhaustive // the switch answers only the keys this grant owns
	case ctxActorIDKey:
		return g.actorID, true
	case ctxActorTypeKey:
		return g.actorType, true
	case ctxProjectIDKey:
		if g.projectID != "" {
			return g.projectID, true
		}
	case ctxOrgIDKey:
		if g.orgID != "" {
			return g.orgID, true
		}
	case ctxEnvironmentIDKey:
		if g.environmentID != "" {
			return g.environmentID, true
		}
	case ctxSessionIDKey:
		if g.sessionID != "" {
			return g.sessionID, true
		}
	case ctxScopesKey:
		if g.hasScopes {
			return g.scopes, true
		}
	case ctxOIDCScopeClaimPresentKey:
		if g.oidcScopeClaimPresent {
			return true, true
		}
	}
	return nil, false
}

// actorRequestContext carries the actor identity and grant in one context node.
// Absent project, organization and scope keys fall back to the parent, as the
// separate context.WithValue calls of withActor did.
type actorRequestContext struct {
	context.Context //nolint:containedctx // The type is itself a context that wraps one.

	grant actorGrant
}

func (c *actorRequestContext) Value(key any) any {
	if k, ok := key.(contextKey); ok {
		if value, ok := c.grant.value(k); ok {
			return value
		}
	}
	return c.Context.Value(key)
}

// apiKeyActorRequestContext carries the actor, the API key it authenticated
// and the prefetched reads that settle attaches, all in one context node.
type apiKeyActorRequestContext struct {
	context.Context //nolint:containedctx // The type is itself a context that wraps one.

	grant        actorGrant
	apiKeyID     string
	apiKey       *domain.APIKey
	dependencies *jobDependencyRead
	quotaRead    any
}

func (c *apiKeyActorRequestContext) Value(key any) any {
	if k, ok := key.(contextKey); ok {
		if value, ok := c.grant.value(k); ok {
			return value
		}
		switch k { //nolint:exhaustive // the switch answers only the keys this node owns
		case ctxAPIKeyIDKey:
			return c.apiKeyID
		case ctxAuthKeyObjKey:
			return c.apiKey
		}
		return c.Context.Value(key)
	}
	switch key.(type) {
	case prefetchContextKey[jobDepsCacheKey, []domain.JobDependency]:
		if c.dependencies != nil {
			return c.dependencies
		}
	case quotaPrefetchKey:
		if c.quotaRead != nil {
			return c.quotaRead
		}
	}
	return c.Context.Value(key)
}

// internalRequestContext carries the management-secret marker and the optional
// project and actor headers of an internal call in one node. Unset project and
// actor values fall through to the parent, as the separate context.WithValue
// calls did.
type internalRequestContext struct {
	context.Context //nolint:containedctx // The type is itself a context that wraps one.

	projectID  string
	actorID    string
	actorType  string
	hasProject bool
	hasActor   bool
}

func (c *internalRequestContext) Value(key any) any {
	if k, ok := key.(contextKey); ok {
		switch k { //nolint:exhaustive // the switch answers only the keys this node owns
		case ctxInternalCallerKey:
			return true
		case ctxProjectIDKey:
			if c.hasProject {
				return c.projectID
			}
		case ctxActorIDKey:
			if c.hasActor {
				return c.actorID
			}
		case ctxActorTypeKey:
			if c.hasActor {
				return c.actorType
			}
		}
	}
	return c.Context.Value(key)
}

// apiKeyRequestContext carries the authenticated API key and its id in one
// context node instead of two context.WithValue nodes.
type apiKeyRequestContext struct {
	context.Context //nolint:containedctx // The type is itself a context that wraps one.

	apiKeyID string
	apiKey   *domain.APIKey
}

func (c *apiKeyRequestContext) Value(key any) any {
	if k, ok := key.(contextKey); ok {
		switch k { //nolint:exhaustive // the switch answers only the keys this node owns
		case ctxAPIKeyIDKey:
			return c.apiKeyID
		case ctxAuthKeyObjKey:
			return c.apiKey
		}
	}
	return c.Context.Value(key)
}
