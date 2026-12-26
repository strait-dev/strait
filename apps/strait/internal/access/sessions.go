package access

import (
	"context"
	"crypto"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/ratelimit"
	"strait/internal/store"
)

const (
	// SessionTokenMaxLifetime is the longest a session token may live.
	SessionTokenMaxLifetime = 5 * time.Minute
	sessionTokenLeeway      = 30 * time.Second
	// SessionRevocationTTL is how long a revoked session is remembered. It
	// outlasts every token issued before the session ended, with room for
	// clock skew between the sign-in service and this one.
	SessionRevocationTTL = SessionTokenMaxLifetime + 5*time.Minute

	sessionTokenUse = "session"
)

// sessionSigningMethods are the algorithms a session token may use. None of
// them is symmetric: this side holds public keys only.
var sessionSigningMethods = []string{"RS256", "ES256", "EdDSA"}

// Session is a verified session token of a person.
type Session struct {
	ID     string
	UserID string
	Email  string
	Name   string
	// ProjectID is the project the person has open, and may be empty.
	ProjectID string
}

type sessionClaims struct {
	jwt.RegisteredClaims

	SessionID string `json:"sid"`
	TokenUse  string `json:"token_use"`
	Email     string `json:"email,omitempty"`
	Name      string `json:"name,omitempty"`
	ProjectID string `json:"project_id,omitempty"`
}

// SigningKeys finds the public key of a token by the key id that it names, which is empty when it names none.
type SigningKeys interface {
	Key(ctx context.Context, kid string) (crypto.PublicKey, error)
	// Close ends what the keys run in the background.
	Close()
}

var (
	_ SigningKeys = (*KeySet)(nil)
	_ SigningKeys = StaticKey{}
)

// SessionVerifier verifies the short-lived tokens the dashboard issues for its
// signed-in users.
type SessionVerifier struct {
	Keys     SigningKeys
	Issuer   string
	Audience string
	// Now is the clock; nil is the wall clock.
	Now func() time.Time
}

// Claims reports whether a token names this verifier's audience. The token is
// not verified: the answer only picks which verifier gets it.
func (v SessionVerifier) Claims(token string) bool {
	var claims jwt.RegisteredClaims
	if _, _, err := jwt.NewParser().ParseUnverified(token, &claims); err != nil {
		return false
	}
	return slices.Contains(claims.Audience, v.Audience)
}

// Verify checks the signature, issuer, audience, and lifetime of a token.
func (v SessionVerifier) Verify(ctx context.Context, token string) (Session, error) {
	now := v.Now
	if now == nil {
		now = time.Now
	}
	claims := &sessionClaims{}
	_, err := jwt.ParseWithClaims(token, claims, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		return v.Keys.Key(ctx, kid)
	},
		jwt.WithValidMethods(sessionSigningMethods),
		jwt.WithIssuer(v.Issuer),
		jwt.WithAudience(v.Audience),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(sessionTokenLeeway),
		jwt.WithTimeFunc(now),
	)
	switch {
	case errors.Is(err, ErrUnavailable):
		return Session{}, denyCause(ErrUnavailable, "signing keys are unavailable", err)
	case errors.Is(err, jwt.ErrTokenExpired):
		return Session{}, denyCause(ErrTokenInvalid, "session token has expired", err)
	case err != nil:
		return Session{}, denyCause(ErrTokenInvalid, "invalid session token", err)
	}
	if claims.Subject == "" || claims.SessionID == "" || claims.TokenUse != sessionTokenUse {
		return Session{}, deny(ErrTokenInvalid, "invalid session token")
	}
	if claims.IssuedAt == nil || claims.ExpiresAt.Sub(claims.IssuedAt.Time) > SessionTokenMaxLifetime {
		return Session{}, deny(ErrTokenInvalid, "session token lives too long")
	}
	return Session{
		ID: claims.SessionID, UserID: claims.Subject, Email: claims.Email, Name: claims.Name,
		ProjectID: claims.ProjectID,
	}, nil
}

// SessionStore reads what decides whether a verified session may act in a
// project.
type SessionStore interface {
	IsSessionRevoked(ctx context.Context, sessionID string) (bool, error)
	GetOrgMembership(ctx context.Context, scope store.ProjectScope, userID string) (domain.OrgMembership, error)
	GetMemberRoleScoped(ctx context.Context, scope store.ProjectScope, userID string) (*domain.ProjectMemberRole, error)
}

var _ SessionStore = (*store.Queries)(nil)

// SessionAuthenticator turns a session token and a project into an Actor.
type SessionAuthenticator struct {
	Verifier SessionVerifier
	Store    SessionStore
	Lockout  Lockout
	// Projectless admits a person who names no project, or whose session names one that they cannot enter. Only
	// a route that needs no project asks for it.
	Projectless bool
}

// Authenticate verifies the token, checks that the session has not ended, and
// admits its user to the project: projectID, or the one the session names when
// the request names none. Either way the user must belong to it: a member of the project's organization, or,
// for a project in no organization, a holder of a role in it. The Actor has no
// RoleID when the user holds no role there; such a user may do only what
// depends on their role in the organization. With Projectless it may have no
// ProjectID either.
//
// Only a token that is refused counts against the address, and only such a
// token is told that the address is locked out: the dashboard calls for every
// person from one address, so the tokens of one must not shut out the others.
// A lockout would not protect a token, because no number of attempts finds a
// signature.
func (a SessionAuthenticator) Authenticate(ctx context.Context, clientIP, token, projectID string) (Actor, Session, error) {
	session, err := a.Verifier.Verify(ctx, token)
	if err != nil {
		return Actor{}, Session{}, a.refuse(ctx, clientIP, err)
	}
	revoked, err := a.Store.IsSessionRevoked(ctx, session.ID)
	if err != nil {
		return Actor{}, Session{}, denyCause(ErrUnavailable, "failed to check the session", err)
	}
	if revoked {
		return Actor{}, Session{}, deny(ErrTokenInvalid, "session has ended")
	}

	named := projectID != ""
	if !named {
		projectID = session.ProjectID
	}
	actor, err := a.admit(ctx, session, projectID)
	if a.Projectless && !named && errors.Is(err, ErrForbidden) {
		return Actor{Kind: KindUser, ID: session.UserID, SessionID: session.ID}, session, nil
	}
	if err != nil {
		return Actor{}, Session{}, err
	}
	return actor, session, nil
}

// Ended reports whether the session no longer lets its person into the project: it was signed out, or the person left
// the organization. What their role there permits is for the caller to check. An error says that it could not be read.
func (a SessionAuthenticator) Ended(ctx context.Context, session Session) (bool, error) {
	revoked, err := a.Store.IsSessionRevoked(ctx, session.ID)
	if err != nil {
		return false, fmt.Errorf("check the session: %w", err)
	}
	if revoked {
		return true, nil
	}
	_, err = a.admit(ctx, session, session.ProjectID)
	if errors.Is(err, ErrForbidden) {
		return true, nil
	}
	return false, err
}

// refuse counts a token that did not verify against its address, and answers for the address once it is locked out.
func (a SessionAuthenticator) refuse(ctx context.Context, clientIP string, err error) error {
	if !errors.Is(err, ErrUnauthenticated) {
		return err
	}
	if check := ratelimit.Check(ctx, a.Lockout, clientIP, ratelimit.AuthScopeSession); check.Blocked {
		return &DeniedError{Kind: ErrLockedOut, Reason: ratelimit.BlockedError(check.RetryAfter), RetryAfter: check.RetryAfter}
	}
	a.Lockout.RecordFailureScoped(ctx, clientIP, ratelimit.AuthScopeSession)
	return err
}

const noProjectAccess = "no access to project"

func (a SessionAuthenticator) admit(ctx context.Context, session Session, projectID string) (Actor, error) {
	if projectID == "" {
		return Actor{}, deny(ErrForbidden, "the session names no project: send X-Project-Id")
	}
	if _, err := uuid.Parse(projectID); err != nil {
		return Actor{}, denyCause(ErrForbidden, noProjectAccess, err)
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return Actor{}, denyCause(ErrForbidden, noProjectAccess, err)
	}
	// Authentication runs before serveAuthenticated applies the final request
	// scope; the role lookup must still name the project so forced RLS lets it
	// see the membership row.
	ctx = store.ProjectScopedContext(ctx, projectID)
	membership, err := a.Store.GetOrgMembership(ctx, scope, session.UserID)
	if errors.Is(err, store.ErrProjectNotFound) {
		return Actor{}, denyCause(ErrForbidden, noProjectAccess, err)
	}
	if err != nil {
		return Actor{}, denyCause(ErrUnavailable, "failed to check project access", err)
	}
	if membership.OrgID != "" && membership.Role == "" {
		return Actor{}, deny(ErrForbidden, noProjectAccess)
	}
	member, err := a.Store.GetMemberRoleScoped(ctx, scope, session.UserID)
	if err != nil {
		return Actor{}, denyCause(ErrUnavailable, "failed to check project access", err)
	}
	actor := Actor{
		Kind:      KindUser,
		ID:        session.UserID,
		ProjectID: projectID,
		SessionID: session.ID,
	}
	if member != nil {
		actor.RoleID = member.RoleID
	} else if membership.OrgID == "" {
		return Actor{}, deny(ErrForbidden, noProjectAccess)
	}
	return actor, nil
}
