package access

import (
	"context"
	"errors"
	"strings"
	"time"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/ratelimit"
	"strait/internal/store"
)

// KeyLookup finds an API key by the hash of its secret. It is the one lookup
// made before a project is known; the project comes from the row it returns,
// never from the request. A hash that no key has is store.ErrAPIKeyNotFound or a
// nil key; any other error is a lookup that could not be made.
type KeyLookup func(ctx context.Context, keyHash string) (*domain.APIKey, error)

// Lockout counts failed attempts per client address.
type Lockout interface {
	IsBlockedScoped(ctx context.Context, ip, scope string) (bool, time.Duration)
	RecordFailureScoped(ctx context.Context, ip, scope string)
	ResetScoped(ctx context.Context, ip, scope string)
}

var _ Lockout = (*ratelimit.AuthLimiter)(nil)

const keyBearerPrefix = "Bearer strait_"

// KeyAuthenticator turns an Authorization header holding an API key into an
// Actor.
type KeyAuthenticator struct {
	Lookup  KeyLookup
	Lockout Lockout
	// Now is the clock expiry and grace are read against; nil means time.Now.
	Now func() time.Time
	// Checked is the lockout read the caller already made for the client address,
	// in a round trip it shared with other reads. Nil means Authenticate reads it.
	Checked *ratelimit.AuthCheck
}

// Authenticate checks the key. It returns the key row beside the actor for the
// caller's bookkeeping. A key that is wrong counts against clientIP; a lookup
// that could not be made is ErrUnavailable and does not, so an outage never locks
// out a caller whose key is right.
func (a KeyAuthenticator) Authenticate(ctx context.Context, clientIP, authorization string) (Actor, *domain.APIKey, error) {
	var check ratelimit.AuthCheck
	if a.Checked != nil {
		check = *a.Checked
	} else {
		check = ratelimit.Check(ctx, a.Lockout, clientIP, ratelimit.AuthScopeAPIKey)
	}
	if check.Blocked {
		return Actor{}, nil, &DeniedError{Kind: ErrLockedOut, Reason: ratelimit.BlockedError(check.RetryAfter), RetryAfter: check.RetryAfter}
	}
	key, err := a.verify(ctx, authorization)
	if err != nil {
		if errors.Is(err, ErrUnauthenticated) {
			a.Lockout.RecordFailureScoped(ctx, clientIP, ratelimit.AuthScopeAPIKey)
		}
		return Actor{}, nil, err
	}
	// A correct key clears the counter, so a few typos before it do not leave
	// the caller locked out.
	ratelimit.Succeed(ctx, a.Lockout, clientIP, ratelimit.AuthScopeAPIKey, check)
	if len(key.Scopes) == 0 {
		return Actor{}, nil, deny(ErrForbidden, "api key has no scopes")
	}
	return KeyActor(key), key, nil
}

// KeyHash is the hash Authenticate looks a key up by, for an Authorization
// header that holds an API key. The second result is false for any other header.
func KeyHash(authorization string) (string, bool) {
	if !strings.HasPrefix(authorization, keyBearerPrefix) {
		return "", false
	}
	return crypto.HashAPIKey(strings.TrimPrefix(authorization, "Bearer ")), true
}

func (a KeyAuthenticator) verify(ctx context.Context, authorization string) (*domain.APIKey, error) {
	hash, ok := KeyHash(authorization)
	if !ok {
		return nil, deny(ErrUnauthenticated, "invalid or missing api key")
	}
	key, err := a.Lookup(ctx, hash)
	if err != nil && !errors.Is(err, store.ErrAPIKeyNotFound) {
		return nil, denyCause(ErrUnavailable, "unable to check the api key", err)
	}
	if err != nil || key == nil {
		return nil, deny(ErrUnauthenticated, "invalid api key")
	}
	now := time.Now()
	if a.Now != nil {
		now = a.Now()
	}
	switch key.LifetimeAt(now) {
	case domain.KeyRevoked:
		return nil, deny(ErrKeyRevoked, "api key has been revoked")
	case domain.KeyExpired:
		return nil, deny(ErrKeyExpired, "api key has expired")
	case domain.KeyGraceEnded:
		return nil, deny(ErrGraceExpired, "api key rotation grace period has ended")
	case domain.KeyLive:
	}
	return key, nil
}

// KeyActor is the actor a verified key stands for.
func KeyActor(key *domain.APIKey) Actor {
	return Actor{
		Kind:          KindAPIKey,
		ID:            "apikey:" + key.ID,
		ProjectID:     key.ProjectID,
		OrgID:         key.OrgID,
		EnvironmentID: key.EnvironmentID,
		Scopes:        append([]string(nil), key.Scopes...),
	}
}
