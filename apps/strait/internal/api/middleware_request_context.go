package api

import (
	"context"

	"strait/internal/domain"
)

// auditRequestContext carries the forensic metadata of a request in one context
// node instead of one context.WithValue node per field. Value answers the same
// keys and falls back to the parent for a key this request did not set.
type auditRequestContext struct {
	context.Context //nolint:containedctx // The type is itself a context that wraps one.

	remoteIP  string
	userAgent string
	requestID string
	traceID   string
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
		}
	}
	return c.Context.Value(key)
}

// actorRequestContext carries the actor identity and grant in one context node.
// Absent project, organization and scope keys fall back to the parent, as the
// separate context.WithValue calls of withActor did.
type actorRequestContext struct {
	context.Context //nolint:containedctx // The type is itself a context that wraps one.

	actorID               string
	actorType             string
	projectID             string
	orgID                 string
	scopes                []string
	hasScopes             bool
	oidcScopeClaimPresent bool
}

func (c *actorRequestContext) Value(key any) any {
	if k, ok := key.(contextKey); ok {
		switch k { //nolint:exhaustive // the switch answers only the keys this node owns
		case ctxActorIDKey:
			return c.actorID
		case ctxActorTypeKey:
			return c.actorType
		case ctxProjectIDKey:
			if c.projectID != "" {
				return c.projectID
			}
		case ctxOrgIDKey:
			if c.orgID != "" {
				return c.orgID
			}
		case ctxScopesKey:
			if c.hasScopes {
				return c.scopes
			}
		case ctxOIDCScopeClaimPresentKey:
			if c.oidcScopeClaimPresent {
				return true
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
