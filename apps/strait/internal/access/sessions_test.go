package access_test

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

// sessionStore is the state a session is admitted against.
type sessionStore struct {
	revoked    map[string]bool
	membership domain.OrgMembership
	role       *domain.ProjectMemberRole
	err        error
}

func (s sessionStore) IsSessionRevoked(_ context.Context, id string) (bool, error) {
	return s.revoked[id], s.err
}

func (s sessionStore) GetOrgMembership(context.Context, store.ProjectScope, string) (domain.OrgMembership, error) {
	return s.membership, nil
}

func (s sessionStore) GetMemberRoleScoped(context.Context, store.ProjectScope, string) (*domain.ProjectMemberRole, error) {
	return s.role, nil
}

func memberOfTestOrg() sessionStore {
	return sessionStore{
		membership: domain.OrgMembership{OrgID: testOrg, Role: domain.OrgRoleMember},
		role:       &domain.ProjectMemberRole{ProjectID: testProject, UserID: "user-1", RoleID: "role-1"},
	}
}

func TestSessionTokenVerification(t *testing.T) {
	t.Parallel()
	issuer := newTestIssuer(t)
	now := time.Now()

	valid := sessionClaims("user-1", "session-1", now)
	changed := func(change jwt.MapClaims) jwt.MapClaims {
		claims := maps.Clone(valid)
		for key, value := range change {
			if value == nil {
				delete(claims, key)
				continue
			}
			claims[key] = value
		}
		return claims
	}

	t.Run("ACC-059 a token the dashboard signed names its user and session", func(t *testing.T) {
		t.Parallel()
		session, err := issuer.verifier().Verify(context.Background(), issuer.sign(t, "key-1", valid))

		require.NoError(t, err)
		assert.Equal(t, access.Session{ID: "session-1", UserID: "user-1"}, session)
	})

	refused := map[string]jwt.MapClaims{
		"ACC-060 an expired token":          sessionClaims("user-1", "session-1", now.Add(-time.Hour)),
		"a token with no expiry":            changed(jwt.MapClaims{"exp": nil}),
		"a token with no issue time":        changed(jwt.MapClaims{"iat": nil}),
		"a token issued in the future":      sessionClaims("user-1", "session-1", now.Add(time.Hour)),
		"a token that lives over 5 minutes": changed(jwt.MapClaims{"exp": now.Add(time.Hour).Unix()}),
		"a token of another issuer":         changed(jwt.MapClaims{"iss": "https://elsewhere.test"}),
		"a token for another audience":      changed(jwt.MapClaims{"aud": "strait-api"}),
		"a token that is not a session":     changed(jwt.MapClaims{"token_use": "access"}),
		"a token with no session id":        changed(jwt.MapClaims{"sid": nil}),
		"a token with no user":              changed(jwt.MapClaims{"sub": nil}),
	}
	for name, claims := range refused {
		t.Run(name+" is invalid", func(t *testing.T) {
			t.Parallel()
			_, err := issuer.verifier().Verify(context.Background(), issuer.sign(t, "key-1", claims))

			require.ErrorIs(t, err, access.ErrTokenInvalid)
			assert.ErrorIs(t, err, access.ErrUnauthenticated)
		})
	}

	t.Run("a symmetric or unsigned token is invalid", func(t *testing.T) {
		t.Parallel()
		symmetric := jwt.NewWithClaims(jwt.SigningMethodHS256, valid)
		symmetric.Header["kid"] = "key-1"
		forged, err := symmetric.SignedString([]byte("a shared secret that is long enough"))
		require.NoError(t, err)
		unsigned, err := jwt.NewWithClaims(jwt.SigningMethodNone, valid).SignedString(jwt.UnsafeAllowNoneSignatureType)
		require.NoError(t, err)

		for _, token := range []string{forged, unsigned, "not-a-token"} {
			_, err := issuer.verifier().Verify(context.Background(), token)
			require.ErrorIs(t, err, access.ErrTokenInvalid)
		}
	})

	t.Run("a token signed by a key the issuer does not publish is invalid", func(t *testing.T) {
		t.Parallel()
		other := newTestIssuer(t)

		_, err := issuer.verifier().Verify(context.Background(), other.sign(t, "key-1", valid))

		require.ErrorIs(t, err, access.ErrTokenInvalid)
	})

	t.Run("an issuer that cannot be reached refuses without blaming the token", func(t *testing.T) {
		t.Parallel()
		down := newTestIssuer(t)
		down.setDown(true)

		_, err := down.verifier().Verify(context.Background(), down.sign(t, "key-1", valid))

		require.ErrorIs(t, err, access.ErrUnavailable)
		assert.NotErrorIs(t, err, access.ErrUnauthenticated)
	})

	t.Run("unknown key ids do not become a fetch each", func(t *testing.T) {
		t.Parallel()
		counted := newTestIssuer(t)
		verifier := counted.verifier()
		_, err := verifier.Verify(context.Background(), counted.sign(t, "key-1", valid))
		require.NoError(t, err)
		stranger := newTestIssuer(t)
		stranger.publish(t, "key-unknown")

		for range 20 {
			_, err := verifier.Verify(context.Background(), stranger.sign(t, "key-unknown", valid))
			require.ErrorIs(t, err, access.ErrTokenInvalid)
		}

		assert.Equal(t, 1, counted.fetched())
	})

	t.Run("only a token naming the session audience is read as a session", func(t *testing.T) {
		t.Parallel()
		verifier := issuer.verifier()

		assert.True(t, verifier.Claims(issuer.sign(t, "key-1", valid)))
		assert.False(t, verifier.Claims(issuer.sign(t, "key-1", changed(jwt.MapClaims{"aud": "strait-api"}))))
		assert.False(t, verifier.Claims("not-a-token"))
	})
}

func TestSessionAdmission(t *testing.T) {
	t.Parallel()
	issuer := newTestIssuer(t)
	token := issuer.sign(t, "key-1", sessionClaims("user-1", "session-1", time.Now()))

	authenticate := func(state sessionStore, projectID string) (access.Actor, error) {
		authenticator := access.SessionAuthenticator{Verifier: issuer.verifier(), Store: state, Lockout: &openLockout{}}
		actor, _, err := authenticator.Authenticate(context.Background(), "10.0.0.1", token, projectID)
		return actor, err
	}

	t.Run("ACC-061 an ended session is refused", func(t *testing.T) {
		t.Parallel()
		state := memberOfTestOrg()
		state.revoked = map[string]bool{"session-1": true}

		_, err := authenticate(state, testProject)

		require.ErrorIs(t, err, access.ErrTokenInvalid)
	})

	t.Run("ACC-061 a revocation that cannot be checked refuses", func(t *testing.T) {
		t.Parallel()
		state := memberOfTestOrg()
		state.err = errors.New("database is down")

		_, err := authenticate(state, testProject)

		require.ErrorIs(t, err, access.ErrUnavailable)
	})

	cases := map[string]struct {
		state   sessionStore
		project string
	}{
		"no project":                       {state: memberOfTestOrg()},
		"a project id that is not an id":   {state: memberOfTestOrg(), project: "'; drop table"},
		"a stranger to the organization":   {state: sessionStore{membership: domain.OrgMembership{OrgID: testOrg}}, project: testProject},
		"no role in a project with no org": {state: sessionStore{}, project: testProject},
		"a role left behind after removal": {state: sessionStore{membership: domain.OrgMembership{OrgID: testOrg}, role: memberOfTestOrg().role}, project: testProject},
	}
	for name, tc := range cases {
		t.Run(name+" is forbidden", func(t *testing.T) {
			t.Parallel()
			_, err := authenticate(tc.state, tc.project)
			require.ErrorIs(t, err, access.ErrForbidden)
		})
	}

	named := sessionClaims("user-1", "session-1", time.Now())
	named["project_id"] = testProject
	namedToken := issuer.sign(t, "key-1", named)
	admit := func(state sessionStore, token, projectID string) (access.Actor, error) {
		authenticator := access.SessionAuthenticator{Verifier: issuer.verifier(), Store: state, Lockout: &openLockout{}}
		actor, _, err := authenticator.Authenticate(context.Background(), "10.0.0.1", token, projectID)
		return actor, err
	}

	t.Run("a request that names no project acts in the session's", func(t *testing.T) {
		t.Parallel()
		actor, err := admit(memberOfTestOrg(), namedToken, "")

		require.NoError(t, err)
		assert.Equal(t, testProject, actor.ProjectID)
	})

	t.Run("a request that names a project overrides the session's", func(t *testing.T) {
		t.Parallel()
		const other = "33333333-3333-3333-3333-333333333333"

		actor, err := admit(memberOfTestOrg(), namedToken, other)

		require.NoError(t, err)
		assert.Equal(t, other, actor.ProjectID)
	})

	t.Run("the session's project is checked like any other", func(t *testing.T) {
		t.Parallel()
		_, err := admit(sessionStore{membership: domain.OrgMembership{OrgID: testOrg}}, namedToken, "")

		require.ErrorIs(t, err, access.ErrForbidden)
	})

	t.Run("a refused token counts toward the lockout", func(t *testing.T) {
		t.Parallel()
		lockout := &openLockout{}
		authenticator := access.SessionAuthenticator{Verifier: issuer.verifier(), Store: memberOfTestOrg(), Lockout: lockout}

		_, _, err := authenticator.Authenticate(context.Background(), "10.0.0.1", "not-a-token", testProject)

		require.ErrorIs(t, err, access.ErrTokenInvalid)
		assert.Equal(t, 1, lockout.failures)
	})

	t.Run("ACC-224 an issuer or a store that cannot answer counts against nobody", func(t *testing.T) {
		t.Parallel()
		down := newTestIssuer(t)
		down.setDown(true)
		broken := memberOfTestOrg()
		broken.err = errors.New("connection refused")
		lockout := &openLockout{}

		for name, authenticator := range map[string]access.SessionAuthenticator{
			"issuer": {Verifier: down.verifier(), Store: memberOfTestOrg(), Lockout: lockout},
			"store":  {Verifier: issuer.verifier(), Store: broken, Lockout: lockout},
		} {
			signer := issuer
			if name == "issuer" {
				signer = down
			}
			token := signer.sign(t, "key-1", sessionClaims("user-1", "session-1", time.Now()))
			_, _, err := authenticator.Authenticate(context.Background(), "10.0.0.1", token, testProject)

			require.ErrorIs(t, err, access.ErrUnavailable, name)
		}
		assert.Zero(t, lockout.failures)
	})
}

type scopedSessionStore struct {
	sessionStore

	ctxs []context.Context
}

func (s *scopedSessionStore) GetOrgMembership(ctx context.Context, scope store.ProjectScope, userID string) (domain.OrgMembership, error) {
	s.ctxs = append(s.ctxs, ctx)
	return s.sessionStore.GetOrgMembership(ctx, scope, userID)
}

func (s *scopedSessionStore) GetMemberRoleScoped(ctx context.Context, scope store.ProjectScope, userID string) (*domain.ProjectMemberRole, error) {
	s.ctxs = append(s.ctxs, ctx)
	return s.sessionStore.GetMemberRoleScoped(ctx, scope, userID)
}

// TestSessionAdmissionScopesProjectLookups_REST_ACC ensures the role lookup
// carries the project scope before the request scope is applied, so forced RLS
// can see the membership row.
func TestSessionAdmissionScopesProjectLookups(t *testing.T) {
	t.Parallel()
	issuer := newTestIssuer(t)
	token := issuer.sign(t, "key-1", sessionClaims("user-1", "session-1", time.Now()))
	state := &scopedSessionStore{sessionStore: memberOfTestOrg()}
	authenticator := access.SessionAuthenticator{Verifier: issuer.verifier(), Store: state, Lockout: &openLockout{}}

	actor, _, err := authenticator.Authenticate(context.Background(), "10.0.0.1", token, testProject)
	require.NoError(t, err)
	assert.Equal(t, "role-1", actor.RoleID)
	require.Len(t, state.ctxs, 2)
	for _, ctx := range state.ctxs {
		project, ok := store.ScopedProject(ctx)
		require.True(t, ok, "auth lookup must carry a project scope")
		assert.Equal(t, testProject, project)
	}
}
