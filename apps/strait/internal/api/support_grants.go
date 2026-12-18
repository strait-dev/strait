package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"

	"strait/internal/access"
	"strait/internal/crypto"
	"strait/internal/debug"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	// supportReadsPerMinute bounds what one support grant reads. A grant has its own bucket, so support staff
	// take nothing from the rate limit of the project.
	supportReadsPerMinute = 30
	// supportRecordTimeout bounds the wait for the Record of the project before a read is refused.
	supportRecordTimeout = 10 * time.Second

	fieldSupportGrant  = "support_grant"
	fieldValuesAllowed = "values_allowed"

	msgSupportRunNotFound = "run not found"
)

// CreateSupportGrantRequest is the body of a new support grant.
type CreateSupportGrantRequest struct {
	Name           string `json:"name" validate:"required,max=255" maxLength:"255" doc:"What the grant is for, such as the number of a support ticket."`
	ExpiresInHours int    `json:"expires_in_hours" validate:"required,min=1,max=72" minimum:"1" maximum:"72"`
	EnvironmentID  string `json:"environment_id,omitempty" doc:"Limits the grant to the runs of one environment."`
	ValuesAllowed  bool   `json:"values_allowed,omitempty" doc:"Shows payloads, outputs, keys and tag values to support staff. Without it they get hashes. Secrets stay hidden in both cases."`
}

// CreateSupportGrantResponse is a new support grant with its key.
type CreateSupportGrantResponse struct {
	domain.SupportGrant

	Key string `json:"key" doc:"The key to give to support staff. It is shown once."`
}

type (
	CreateSupportGrantInput  struct{ Body CreateSupportGrantRequest }
	CreateSupportGrantOutput struct{ Body CreateSupportGrantResponse }

	ListSupportGrantsInput struct {
		Limit  string `query:"limit"`
		Cursor string `query:"cursor"`
	}
	ListSupportGrantsOutput struct{ Body PaginatedResponse }

	RevokeSupportGrantInput struct {
		GrantID string `path:"grantID"`
	}
	RevokeSupportGrantOutput struct{}
)

func generateSupportKey() (string, error) {
	secret := make([]byte, domain.SupportKeySecretLen/2)
	if _, err := rand.Read(secret); err != nil {
		return "", fmt.Errorf("generate support key: %w", err)
	}
	return domain.SupportKeyTag + hex.EncodeToString(secret), nil
}

// handleCreateSupportGrant makes a grant and shows its key once. The grant, its Record entry and the answer
// stand or fall together: the request transaction is rolled back when the entry cannot be written.
func (s *Server) handleCreateSupportGrant(ctx context.Context, input *CreateSupportGrantInput) (*CreateSupportGrantOutput, error) {
	req := input.Body
	scope, err := supportGrantScope(ctx)
	if err != nil {
		return nil, err
	}
	// The role is read past the cache: an admin that lost the role a moment ago gives nobody access.
	if err := access.CanGrantSupport(ctx, requestPermissions{s: s, fresh: true}, accessActor(ctx), scope.ProjectID()); err != nil {
		return nil, accessError(err)
	}
	if err := s.validateAPIKeyEnvironment(ctx, scope.ProjectID(), req.EnvironmentID); err != nil {
		return nil, err
	}
	key, err := generateSupportKey()
	if err != nil {
		return nil, internalError("failed to generate support key", err)
	}
	grant := domain.SupportGrant{
		ProjectID: scope.ProjectID(), EnvironmentID: req.EnvironmentID, Name: req.Name,
		KeyHash: crypto.HashToken(crypto.TokenKindSupportKey, key), KeyPrefix: key[:domain.SupportKeyPrefixLen],
		ValuesAllowed: req.ValuesAllowed, CreatedBy: actorFromContext(ctx),
	}
	err = s.supportGrantStore().CreateSupportGrant(ctx, scope, &grant, time.Duration(req.ExpiresInHours)*time.Hour)
	if errors.Is(err, store.ErrSupportGrantLimit) {
		return nil, huma.Error409Conflict(fmt.Sprintf("the project has %d open support grants; revoke one first", domain.MaxOpenSupportGrants))
	}
	if err != nil {
		return nil, internalError("failed to create support grant", err)
	}
	if err := s.createRequiredAuditEvent(ctx, domain.AuditActionSupportGrantCreated, fieldSupportGrant, grant.ID, map[string]any{
		fieldName: grant.Name, fieldKeyPrefix: grant.KeyPrefix, fieldExpiresAt: grant.ExpiresAt,
		fieldEnvironmentID: grant.EnvironmentID, fieldValuesAllowed: grant.ValuesAllowed,
	}); err != nil {
		return nil, internalError("failed to record the support grant", err)
	}
	return &CreateSupportGrantOutput{Body: CreateSupportGrantResponse{SupportGrant: grant, Key: key}}, nil
}

func (s *Server) handleListSupportGrants(ctx context.Context, input *ListSupportGrantsInput) (*ListSupportGrantsOutput, error) {
	scope, err := supportGrantScope(ctx)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	grants, err := s.supportGrantStore().ListSupportGrants(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list support grants", err)
	}
	return &ListSupportGrantsOutput{Body: paginatedResult(grants, limit, func(g domain.SupportGrant) string { return rowCursor(g.CreatedAt, g.ID) })}, nil
}

func (s *Server) handleRevokeSupportGrant(ctx context.Context, input *RevokeSupportGrantInput) (*RevokeSupportGrantOutput, error) {
	scope, err := supportGrantScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.supportGrantStore().RevokeSupportGrant(ctx, scope, input.GrantID); err != nil {
		return nil, lookupError(err, store.ErrSupportGrantNotFound, "support grant not found", "failed to revoke support grant")
	}
	if err := s.createRequiredAuditEvent(ctx, domain.AuditActionSupportGrantRevoked, fieldSupportGrant, input.GrantID, nil); err != nil {
		return nil, internalError("failed to record the end of the support grant", err)
	}
	return &RevokeSupportGrantOutput{}, nil
}

// supportGrantScope is the project whose grants the caller manages. A grant can open the whole project, so a key
// of one environment manages none.
func supportGrantScope(ctx context.Context) (store.ProjectScope, error) {
	if err := requireProjectWideScope(ctx, "support grant management"); err != nil {
		return store.ProjectScope{}, err
	}
	return requestProjectScope(projectIDFromContext(ctx))
}

// supportKeyFirst sends a request with a support key to the support reader, and every other one on. It stands
// before authentication on the debug bundle route and nowhere else: everywhere else a support key is an unknown
// API key.
func (s *Server) supportKeyFirst(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if access.HoldsSupportKey(r.Header.Get("Authorization")) {
			s.handleReadSupportBundle(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// handleReadSupportBundle sends the debug bundle of a run to support staff. Whatever the reason a key does not
// open the run, the answer is that of a run that does not exist.
//
// The grant is checked twice: before the read, and with the Record entry after it. Nothing is sent before the
// second one, so a grant that ended during the read, or a read that cannot be recorded, gives nothing out.
func (s *Server) handleReadSupportBundle(w http.ResponseWriter, r *http.Request) {
	auth := access.SupportAuthenticator{Lookup: s.lookupSupportGrant, Lockout: s.authLimiter}
	actor, grant, err := auth.Authenticate(r.Context(), clientIPFromRequest(r, s.trustedProxies), r.Header.Get("Authorization"))
	if err != nil {
		recordAuthDecision(r.Context(), fieldSupportGrant, fieldFailure)
		if errors.Is(err, access.ErrUnauthenticated) {
			err = huma.Error404NotFound(msgSupportRunNotFound)
		} else {
			err = accessError(err)
		}
		writeTypedError(w, r, err)
		return
	}
	recordAuthDecision(r.Context(), fieldSupportGrant, fieldSuccess)
	telemetry.SetSpanTenant(r.Context(), actor.ProjectID, actor.EnvironmentID)
	if s.rateLimiter != nil && !s.rateLimiter.AllowOrLocal(r.Context(), "rl:support_grant:"+grant.ID, supportReadsPerMinute, time.Minute).Allowed {
		w.Header().Set(headerRetryAfter, "60")
		respondError(w, r, http.StatusTooManyRequests, "rate limit exceeded")
		return
	}

	s.serveAuthenticatedContext(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, runID := r.Context(), chi.URLParam(r, "runID")
		scope, err := s.supportBundleScope(ctx, grant, runID)
		if err != nil {
			writeTypedError(w, r, err)
			return
		}
		s.sendDebugBundle(w, r, debugBundleRead{
			scope: scope, runID: runID,
			policy: debug.Policy{Reader: debug.ReaderSupport, ValuesAllowed: grant.ValuesAllowed},
			beforeSend: func(ctx context.Context) error {
				return s.recordSupportRead(ctx, grant, runID)
			},
		})
	}), w, r, withActor(r.Context(), actor))
}

func (s *Server) lookupSupportGrant(ctx context.Context, keyHash string) (*domain.SupportGrant, error) {
	// The key names the project, so it is found before there is one.
	return s.supportGrantStore().GetOpenSupportGrantByHash(store.PlatformContext(ctx, store.PlatformCredential), keyHash)
}

// supportBundleScope is debugBundleScope for a support grant. A grant of one environment opens only the runs that
// are in it. A pipeline run of no environment is not, also when all of its jobs are.
func (s *Server) supportBundleScope(ctx context.Context, grant *domain.SupportGrant, runID string) (store.TenantScope, error) {
	found, err := s.findBundleRun(ctx, runID)
	outside := found.pipeline != nil && grant.EnvironmentID != "" && found.pipeline.EnvironmentID != grant.EnvironmentID
	if err == nil && (found.projectID != grant.ProjectID || outside) {
		err = huma.Error404NotFound(msgSupportRunNotFound)
	}
	if err != nil {
		if status, ok := errors.AsType[huma.StatusError](err); ok && status.GetStatus() < http.StatusInternalServerError {
			err = huma.Error404NotFound(msgSupportRunNotFound)
		}
		return nil, err
	}
	return requestScopeIn(ctx, grant.ProjectID)
}

// recordSupportRead writes that support staff read a bundle, or returns why it may not be sent.
func (s *Server) recordSupportRead(ctx context.Context, grant *domain.SupportGrant, runID string) error {
	entry, err := s.buildAuditEvent(ctx, domain.AuditActionSupportBundleRead, "run", runID, map[string]any{
		"grant_id": grant.ID, fieldValuesAllowed: grant.ValuesAllowed,
	})
	if err != nil {
		return internalError("failed to record the read of the debug bundle", err)
	}
	if entry == nil {
		return internalError("failed to record the read of the debug bundle", errors.New("audit event was not built"))
	}
	scope, err := requestProjectScope(grant.ProjectID)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, supportRecordTimeout)
	defer cancel()
	if err := s.supportGrantStore().RecordSupportRead(ctx, scope, grant.ID, *entry); err != nil {
		return lookupError(err, store.ErrSupportGrantNotFound, msgSupportRunNotFound, "failed to record the read of the debug bundle")
	}
	return nil
}
