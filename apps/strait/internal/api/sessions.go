package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/config"
	"strait/internal/httputil"
)

const selfGrantPath = "/v1/members/self-grant"

// isOrganizationRoute reports the routes a signed-in member without a role in
// the project may reach. Each checks the person's organization role itself:
// granting themselves a role, listing the organization's keys, reading or
// changing its cost budgets, and approving a run one of them holds.
func isOrganizationRoute(r *http.Request) bool {
	path := strings.TrimSuffix(r.URL.Path, "/")
	if isOrganizationBudgetRoute(r.Method, path) {
		return true
	}
	switch r.Method {
	case http.MethodPost:
		return path == selfGrantPath || isHoldApprovalRoute(path)
	case http.MethodGet:
		return path == routeAPIKeys && r.URL.Query().Get(fieldOrgID) != ""
	}
	return false
}

func isHoldApprovalRoute(path string) bool {
	rest, ok := strings.CutPrefix(path, "/v1/cost-holds/")
	if !ok {
		return false
	}
	runID, ok := strings.CutSuffix(rest, "/approve")
	return ok && runID != "" && !strings.Contains(runID, "/")
}

func isOrganizationBudgetRoute(method, path string) bool {
	rest, ok := strings.CutPrefix(path, "/v1/organizations/")
	if !ok {
		return false
	}
	parts := strings.Split(rest, "/")
	switch {
	case len(parts) == 2 && parts[1] == "cost-budgets":
		return method == http.MethodGet || method == http.MethodPut
	case len(parts) == 2 && parts[1] == "cost-budget-timezone":
		return method == http.MethodPut
	case len(parts) == 3 && parts[1] == "cost-budgets":
		return method == http.MethodDelete
	}
	return false
}

// newKeySetClient fetches signing keys. The URL is operator configuration, so
// private addresses are allowed. A redirect could point the fetch elsewhere, so
// none is followed.
func newKeySetClient() *http.Client {
	return &http.Client{
		Timeout:       10 * time.Second,
		Transport:     httputil.NewExternalTransport(httputil.AllowPrivate(true)),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// newSessionVerifier is nil when sessions are not configured.
func newSessionVerifier(cfg *config.Config) *access.SessionVerifier {
	if cfg == nil || !cfg.SessionsEnabled() {
		return nil
	}
	return &access.SessionVerifier{
		Keys:     access.NewKeySet(cfg.SessionJWKSURL, newKeySetClient(), nil),
		Issuer:   cfg.SessionIssuer,
		Audience: cfg.SessionAudience,
	}
}

// sessionAuth authenticates a signed-in person by their session token. The
// X-Actor headers are never read here: the token is the identity. X-Project-Id
// is optional: without it the session's own project is used.
func (s *Server) sessionAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		authenticator := access.SessionAuthenticator{Verifier: *s.sessions, Store: s.store, Lockout: s.authLimiter}
		actor, session, err := authenticator.Authenticate(r.Context(), clientIPFromRequest(r, s.trustedProxies),
			token, canonicalID(strings.TrimSpace(r.Header.Get("X-Project-Id"))))
		if err != nil {
			s.refuseSession(w, r, err)
			return
		}
		if actor.RoleID == "" && !isOrganizationRoute(r) {
			recordAuthDecision(r.Context(), "session", fieldFailure)
			respondError(w, r, http.StatusForbidden, "no access to project")
			return
		}
		recordAuthDecision(r.Context(), "session", fieldSuccess)

		ctx := context.WithValue(r.Context(), ctxActorIDKey, actor.ID)
		ctx = context.WithValue(ctx, ctxActorTypeKey, string(access.KindUser))
		// Empty and not nil: a nil list reads as the management secret.
		ctx = context.WithValue(ctx, ctxScopesKey, []string{})
		ctx = context.WithValue(ctx, ctxProjectIDKey, actor.ProjectID)
		s.syncKnownActor(ctx, actor.ID, session.Email, session.Name)

		s.serveAuthenticated(next, w, r.WithContext(ctx))
	})
}

func (s *Server) refuseSession(w http.ResponseWriter, r *http.Request, err error) {
	decision := fieldFailure
	switch {
	case errors.Is(err, access.ErrLockedOut):
		decision = "throttled"
		recordAuthRateLimitThrottled(r.Context(), "session")
	case errors.Is(err, access.ErrUnavailable):
		slog.Warn("session authentication unavailable", fieldError, err)
	}
	recordAuthDecision(r.Context(), "session", decision)
	respondAccessError(w, r, err)
}

// actorSyncCooldown is how often a person who has not changed is written again.
const actorSyncCooldown = time.Minute

// syncKnownActor keeps the name and email shown for a person, off the request
// path.
func (s *Server) syncKnownActor(ctx context.Context, actorID, email, name string) {
	if s.actorSyncer == nil || !s.actorSyncs.Claim(actorID, email+"\x00"+name) {
		return
	}
	syncCtx := context.WithoutCancel(ctx)
	s.bgPool.Submit(func() {
		syncCtx2, cancel := context.WithTimeout(syncCtx, 2*time.Second)
		defer cancel()
		if err := s.actorSyncer.UpsertKnownActor(syncCtx2, actorID, email, name); err != nil {
			s.actorSyncs.Forget(actorID)
			slog.Warn("failed to sync actor", "actor_id", actorID, fieldError, err)
		}
	})
}

type revokeSessionsRequest struct {
	SessionIDs []string `json:"session_ids" validate:"required,min=1,max=1000,dive,required,max=255"`
}

type RevokeSessionsInput struct{ Body revokeSessionsRequest }

// handleRevokeSessions records sessions the sign-in service ended. Their tokens
// stop working at once.
func (s *Server) handleRevokeSessions(ctx context.Context, input *RevokeSessionsInput) (*struct{}, error) {
	if !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("revoking sessions requires the internal secret")
	}
	if err := s.store.RevokeSessions(ctx, input.Body.SessionIDs, time.Now().Add(access.SessionRevocationTTL)); err != nil {
		return nil, internalError("failed to revoke sessions", fmt.Errorf("%d sessions: %w", len(input.Body.SessionIDs), err))
	}
	return noBody[struct{}]()
}
