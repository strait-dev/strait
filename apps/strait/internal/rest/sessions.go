package rest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/httputil"
)

const (
	selfGrantPath = "/v2/members/self-grant"
	apiKeysPath   = "/v2/api-keys" //nolint:gosec // A path, not a credential.
	projectsPath  = "/v2/projects"
	mePath        = "/v2/me"
)

// isOrganizationRoute reports the routes a signed-in member without a role in
// the project may reach. Each checks the person's organization role itself:
// granting themselves a role, listing the organization's keys, reading or
// changing its cost budgets and the thresholds of its anomalies, reading its usage, approving a run one of its
// budgets holds, and creating or deleting a project. The other one is who the
// caller is, which shows nothing else.
func isOrganizationRoute(r *http.Request) bool {
	path := strings.TrimSuffix(r.URL.Path, "/")
	if isOrganizationBudgetRoute(r.Method, path) || isProjectlessRoute(r) {
		return true
	}
	switch r.Method {
	case http.MethodPost:
		return path == selfGrantPath || isHoldApprovalRoute(path)
	case http.MethodGet:
		return path == apiKeysPath && r.URL.Query().Get(fieldOrgID) != ""
	case http.MethodDelete:
		id, ok := strings.CutPrefix(path, projectsPath+"/")
		return ok && id != "" && !strings.Contains(id, "/")
	}
	return false
}

// isProjectlessRoute reports the routes that a person reaches without a project: their session names none, or one
// that is gone or closed to them. Many checks take a caller without a project for the operator, so a route goes here
// only when it checks the person itself.
func isProjectlessRoute(r *http.Request) bool {
	path := strings.TrimSuffix(r.URL.Path, "/")
	if isProjectCreation(r) || r.Method == http.MethodGet && path == mePath {
		return true
	}
	rest, ok := strings.CutPrefix(path, organizationPrefix+"/")
	orgID, page, ok2 := strings.Cut(rest, "/")
	if !ok || !ok2 || orgID == "" {
		return false
	}
	return r.Method == http.MethodGet && slices.Contains(organizationUsageReads, page) ||
		r.Method == http.MethodPatch && page == anomalySettings
}

const anomalySettings = "anomaly-settings"

// organizationUsageReads are the reads under an organization that its owners and admins make.
var organizationUsageReads = []string{"usage-history", "usage-by-project", "usage-anomalies", "usage-export", anomalySettings}

func isProjectCreation(r *http.Request) bool {
	return r.Method == http.MethodPost && strings.TrimSuffix(r.URL.Path, "/") == projectsPath
}

// namedProject is the project that a person's request acts in, as its header says. Creating a project acts in none:
// the transaction of another project sees neither the slugs of the organization nor its deleted projects.
func namedProject(r *http.Request) string {
	if isProjectCreation(r) {
		return ""
	}
	return projectIDOf(r.Header.Get("X-Project-Id"))
}

func isHoldApprovalRoute(path string) bool {
	rest, ok := strings.CutPrefix(path, "/v2/cost-holds/")
	if !ok {
		return false
	}
	runID, ok := strings.CutSuffix(rest, "/approve")
	return ok && runID != "" && !strings.Contains(runID, "/")
}

func isOrganizationBudgetRoute(method, path string) bool {
	rest, ok := strings.CutPrefix(path, organizationPrefix+"/")
	if !ok {
		return false
	}
	parts := strings.Split(rest, "/")
	switch {
	case len(parts) == 2 && parts[1] == "cost-budgets":
		return method == http.MethodGet || method == http.MethodPost
	case len(parts) == 2 && parts[1] == "cost-budget-timezone":
		return method == http.MethodGet || method == http.MethodPatch
	case len(parts) == 3 && parts[1] == "cost-budgets":
		return method == http.MethodDelete || method == http.MethodGet || method == http.MethodPatch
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
		Keys:     sessionKeys(cfg),
		Issuer:   cfg.SessionIssuer,
		Audience: cfg.SessionAudience,
	}
}

func sessionKeys(cfg *config.Config) access.SigningKeys {
	if cfg.SessionPublicKeyPEM == "" {
		return access.NewKeySet(cfg.SessionJWKSURL, newKeySetClient(), nil)
	}
	// The config refuses a key that cannot be read. With none here, no token verifies.
	key, err := crypto.ParsePublicKeyPEM(cfg.SessionPublicKeyPEM)
	if err != nil {
		slog.Error("SESSION_PUBLIC_KEY_PEM cannot be read; no session is accepted", fieldError, err)
	}
	return access.StaticKey{Public: key}
}

// sessionAuth authenticates a signed-in person by their session token. The
// X-Actor headers are never read here: the token is the identity. X-Project-Id
// is optional: without it the session's own project is used.
func (s *Server) sessionAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		authenticator := s.sessionAuthenticator()
		authenticator.Projectless = isProjectlessRoute(r)
		actor, session, err := authenticator.Authenticate(r.Context(), clientIPFromRequest(r, s.trustedProxies), token, namedProject(r))
		if err != nil {
			s.refuseSession(w, r, err)
			return
		}
		if isProjectCreation(r) {
			actor.ProjectID, actor.RoleID = "", ""
		}
		if actor.RoleID == "" && !isOrganizationRoute(r) {
			recordAuthDecision(r.Context(), "session", fieldFailure)
			respondError(w, r, http.StatusForbidden, "no access to project")
			return
		}
		recordAuthDecision(r.Context(), "session", fieldSuccess)

		ctx := withActor(r.Context(), actor)
		s.syncKnownActor(ctx, actor.ID, session.Email, session.Name)

		s.serveAuthenticated(next, w, r.WithContext(ctx))
	})
}

func (s *Server) sessionAuthenticator() access.SessionAuthenticator {
	return access.SessionAuthenticator{Verifier: *s.sessions, Store: s.store, Lockout: s.authLimiter}
}

func sessionIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(ctxSessionIDKey).(string)
	return id
}

func (s *Server) refuseSession(w http.ResponseWriter, r *http.Request, err error) {
	decision := fieldFailure
	switch {
	case errors.Is(err, access.ErrLockedOut):
		decision = authOutcomeThrottled
		recordAuthRateLimitThrottled(r.Context(), "session")
	case errors.Is(err, access.ErrUnavailable):
		slog.WarnContext(r.Context(), "session authentication unavailable", fieldError, err)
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
	s.runInBackground("actor sync", func() {
		synced := false
		defer func() {
			// A write that failed or panicked is tried again on the next request.
			if !synced {
				s.actorSyncs.Forget(actorID)
			}
		}()
		syncCtx2, cancel := context.WithTimeout(syncCtx, 2*time.Second)
		defer cancel()
		if err := s.actorSyncer.UpsertKnownActor(syncCtx2, actorID, email, name); err != nil {
			slog.WarnContext(syncCtx2, "failed to sync actor", "actor_id", actorID, fieldError, err)
			return
		}
		synced = true
	})
}

type revokeSessionsRequest struct {
	SessionIDs []string `json:"session_ids" validate:"required,min=1,max=1000,dive,required,max=255"`
}

type RevokeSessionsInput struct{ Body revokeSessionsRequest }

type RevokeSessionsOutput struct{ Body RevokedSessions }

type RevokedSessions struct {
	SessionIDs []string `json:"session_ids" doc:"The sessions whose tokens stopped working"`
}

// handleRevokeSessions records sessions the sign-in service ended. Their tokens
// stop working at once.
func (s *Server) handleRevokeSessions(ctx context.Context, input *RevokeSessionsInput) (*RevokeSessionsOutput, error) {
	if !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("revoking sessions requires the internal secret")
	}
	if err := s.sessionStore().RevokeSessions(ctx, input.Body.SessionIDs, time.Now().Add(access.SessionRevocationTTL)); err != nil {
		return nil, internalError("failed to revoke sessions", fmt.Errorf("%d sessions: %w", len(input.Body.SessionIDs), err))
	}
	return &RevokeSessionsOutput{Body: RevokedSessions{SessionIDs: input.Body.SessionIDs}}, nil
}
