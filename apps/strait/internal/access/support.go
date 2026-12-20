package access

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/ratelimit"
	"strait/internal/store"
)

const supportBearerPrefix = "Bearer " + domain.SupportKeyTag

// SupportGrantLookup finds the open grant of a support key by the hash of the key. The answer must come from the
// database each time: a grant that expired or was revoked is store.ErrSupportGrantNotFound at once.
type SupportGrantLookup func(ctx context.Context, keyHash string) (*domain.SupportGrant, error)

// SupportAuthenticator turns an Authorization header that holds a support key into an Actor.
type SupportAuthenticator struct {
	Lookup  SupportGrantLookup
	Lockout Lockout
}

// HoldsSupportKey reports whether an Authorization header names a support key, good or not.
func HoldsSupportKey(authorization string) bool {
	return strings.HasPrefix(authorization, supportBearerPrefix)
}

// Authenticate checks the key. A key that opens nothing is ErrUnauthenticated, with no word on why, and counts
// against clientIP. A lookup that could not be made is ErrUnavailable and does not.
func (a SupportAuthenticator) Authenticate(ctx context.Context, clientIP, authorization string) (Actor, *domain.SupportGrant, error) {
	check := ratelimit.Check(ctx, a.Lockout, clientIP, ratelimit.AuthScopeSupportKey)
	if check.Blocked {
		return Actor{}, nil, &DeniedError{Kind: ErrLockedOut, Reason: ratelimit.BlockedError(check.RetryAfter), RetryAfter: check.RetryAfter}
	}
	grant, err := a.find(ctx, authorization)
	if err != nil {
		if errors.Is(err, ErrUnauthenticated) {
			a.Lockout.RecordFailureScoped(ctx, clientIP, ratelimit.AuthScopeSupportKey)
		}
		return Actor{}, nil, err
	}
	ratelimit.Succeed(ctx, a.Lockout, clientIP, ratelimit.AuthScopeSupportKey, check)
	return Actor{
		Kind: KindSupport, ID: "support:" + grant.ID, ProjectID: grant.ProjectID, EnvironmentID: grant.EnvironmentID,
		// Empty and not nil: the grant holds no permission.
		Scopes: []string{},
	}, grant, nil
}

func (a SupportAuthenticator) find(ctx context.Context, authorization string) (*domain.SupportGrant, error) {
	secret, ok := strings.CutPrefix(authorization, supportBearerPrefix)
	if _, err := hex.DecodeString(secret); !ok || err != nil || len(secret) != domain.SupportKeySecretLen {
		return nil, deny(ErrUnauthenticated, "invalid support key")
	}
	grant, err := a.Lookup(ctx, crypto.HashToken(crypto.TokenKindSupportKey, domain.SupportKeyTag+secret))
	if err != nil && !errors.Is(err, store.ErrSupportGrantNotFound) {
		return nil, denyCause(ErrUnavailable, "unable to check the support key", err)
	}
	if err != nil || grant == nil || grant.ID == "" || grant.ProjectID == "" {
		return nil, deny(ErrUnauthenticated, "invalid support key")
	}
	return grant, nil
}

// CanGrantSupport admits the person who gives support staff access to a project: an admin of it, signed in as
// themselves. The management secret is refused, because the staff it lets in hold it, and so is an API key, which
// is no person and which that secret can make.
func CanGrantSupport(ctx context.Context, perms Permissions, actor Actor, projectID string) error {
	if actor.Kind != KindUser {
		return deny(ErrForbidden, "only a signed-in admin of the project can make a support grant")
	}
	return Authorize(ctx, perms, actor, Request{Permission: domain.PermissionAll, ProjectID: projectID})
}
