package rest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// maxAPIKeyDurationDays caps expires_in_days and rotation_interval_days at
// 100 years. time.Duration(days)*24*time.Hour overflows once days exceeds
// ~106,750, and even an "expires never" intent is not a good reason to
// open the API to user-controlled int64 overflow.
const maxAPIKeyDurationDays = domain.MaxAPIKeyDurationDays

type CreateAPIKeyRequest struct {
	ProjectID            string   `json:"project_id" required:"false" validate:"required" doc:"The project of the caller when it is left out"`
	OrgID                string   `json:"organization_id,omitempty"`
	Name                 string   `json:"name" validate:"required,max=255"`
	Scopes               []string `json:"scopes" doc:"The permissions of the key, at least one"`
	ExpiresIn            *int     `json:"expires_in_days,omitempty" validate:"omitempty,min=1,max=36500" doc:"Days until the key ends, 1 to 36500. Required unless the project sets max_key_lifetime_days, which then gives a key that names none that lifetime."`
	EnvironmentID        string   `json:"environment_id,omitempty"`
	RotationIntervalDays *int     `json:"rotation_interval_days,omitempty" validate:"omitempty,min=1,max=36500"`
	RotationWebhookURL   string   `json:"rotation_webhook_url,omitempty" validate:"omitempty,url,max=2048"`
}

// CreateAPIKeyResponse is the new key with the two secrets that no other answer has.
type CreateAPIKeyResponse struct {
	APIKey

	Key                   string `json:"key" doc:"The key itself. Keep it now: no other answer has it."`
	RotationWebhookSecret string `json:"rotation_webhook_secret,omitempty" doc:"Signs the calls to rotation_webhook_url. No other answer has it."`
}

type RotateAPIKeyRequest struct {
	GracePeriodSecs int `json:"grace_period_secs,omitempty" doc:"How long the old key still works. An hour when it is left out, seven days at most"`
}

// CreateInstanceAPIKeyRequest is CreateAPIKeyRequest for the operator of the server, who names the project in the path.
type CreateInstanceAPIKeyRequest struct {
	OrgID                string   `json:"organization_id,omitempty" doc:"Makes a key of the organization of the project, which reads all its projects"`
	Name                 string   `json:"name" validate:"required,max=255"`
	Scopes               []string `json:"scopes" doc:"The permissions of the key, at least one"`
	ExpiresIn            *int     `json:"expires_in_days,omitempty" validate:"omitempty,min=1,max=36500" doc:"Days until the key ends, 1 to 36500. Required unless the project sets max_key_lifetime_days, which then gives a key that names none that lifetime."`
	EnvironmentID        string   `json:"environment_id,omitempty"`
	RotationIntervalDays *int     `json:"rotation_interval_days,omitempty" validate:"omitempty,min=1,max=36500"`
	RotationWebhookURL   string   `json:"rotation_webhook_url,omitempty" validate:"omitempty,url,max=2048"`
}

type CreateInstanceAPIKeyInput struct {
	ProjectID string `path:"project_id"`
	Body      CreateInstanceAPIKeyRequest
}

// handleCreateInstanceAPIKey makes a key of a project that exists and can be changed, with every check of
// handleCreateAPIKey.
func (s *Server) handleCreateInstanceAPIKey(ctx context.Context, input *CreateInstanceAPIKeyInput) (*CreateAPIKeyOutput, error) {
	if !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("this route requires the internal secret")
	}
	scope, err := access.ProjectPaths{Store: s.store}.Scope(ctx, accessActor(ctx), access.ProjectSuspend, input.ProjectID)
	if errors.Is(err, access.ErrForbidden) {
		// A request that acts in a project reaches the others of its organization and no more.
		return nil, huma.Error404NotFound(messageProjectNotFound)
	}
	if err != nil {
		return nil, accessError(err)
	}
	// A project with no row counts as writable, and a key of a mistyped id would work.
	if _, err := s.projectStore().GetProject(ctx, scope); errors.Is(err, store.ErrProjectNotFound) {
		return nil, huma.Error404NotFound(messageProjectNotFound)
	} else if err != nil {
		return nil, projectAPIError(err, "read")
	}
	if err := s.projectService().RequireWritable(ctx, scope); err != nil {
		return nil, projectAPIError(err, "create a key of")
	}
	// The key, its checks and its audit entry are of the project of the path.
	ctx = auditContextWithProject(ctx, scope.ProjectID())
	req := input.Body
	return s.handleCreateAPIKey(ctx, &CreateAPIKeyInput{Body: CreateAPIKeyRequest{
		ProjectID: scope.ProjectID(), OrgID: req.OrgID, Name: req.Name, Scopes: req.Scopes, ExpiresIn: req.ExpiresIn,
		EnvironmentID: req.EnvironmentID, RotationIntervalDays: req.RotationIntervalDays, RotationWebhookURL: req.RotationWebhookURL,
	}})
}

func generateAPIKey() (string, error) { return crypto.NewAPIKey() }

func hashAPIKey(key string) string { return crypto.HashAPIKey(key) }

type (
	CreateAPIKeyInput  struct{ Body CreateAPIKeyRequest }
	CreateAPIKeyOutput struct{ Body CreateAPIKeyResponse }
)

//nolint:gocognit,gocyclo,maintidx,cyclop // Key issuance is auth code; scope, environment and role checks stay in one place.
func (s *Server) handleCreateAPIKey(ctx context.Context, input *CreateAPIKeyInput) (*CreateAPIKeyOutput, error) {
	req := input.Body
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if callerEnv := environmentIDFromContext(ctx); callerEnv != "" && req.EnvironmentID != callerEnv {
		return nil, huma.Error404NotFound("environment not found")
	}
	if err := s.validateAPIKeyEnvironment(ctx, req.ProjectID, req.EnvironmentID); err != nil {
		return nil, err
	}
	if req.OrgID != "" {
		if err := s.organizations().CanCreateKey(ctx, accessActor(ctx), req.ProjectID, req.OrgID); err != nil {
			return nil, accessError(err)
		}
	}
	rawKey, err := generateAPIKey()
	if err != nil {
		return nil, internalError("failed to generate api key", err)
	}
	if len(req.Scopes) == 0 {
		return nil, huma.Error400BadRequest("scopes must contain at least one explicit permission")
	}
	if err := domain.ValidatePermissions(req.Scopes); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if err := validateEnvironmentKeyScopes(req.EnvironmentID, req.Scopes); err != nil {
		return nil, err
	}
	// Prevent scope escalation: the caller cannot create a key with
	// scopes broader than their own effective permissions.
	if err := s.validateCallerCanGrantPermissions(ctx, req.Scopes); err != nil {
		return nil, err
	}
	if req.ExpiresIn != nil && *req.ExpiresIn <= 0 {
		return nil, huma.Error400BadRequest("expires_in_days must be greater than 0")
	}
	if req.RotationWebhookURL != "" {
		if err := s.outboundGuard().ValidateHTTPS(ctx, req.RotationWebhookURL); err != nil {
			slog.Warn("rotation webhook URL rejected", "url", httputil.RedactURLForLog(req.RotationWebhookURL), fieldError, err)
			return nil, huma.Error400BadRequest("invalid rotation_webhook_url")
		}
	}
	rotationIntervalConfigured := req.RotationIntervalDays != nil && *req.RotationIntervalDays > 0
	rotationWebhookMissing := req.RotationWebhookURL == ""
	if rotationIntervalConfigured && rotationWebhookMissing {
		return nil, huma.Error400BadRequest("rotation_webhook_url is required when rotation_interval_days is set")
	}

	var expiresAt *time.Time
	if req.ExpiresIn != nil {
		t := time.Now().Add(time.Duration(*req.ExpiresIn) * 24 * time.Hour)
		expiresAt = &t
	}

	expiresAt, err = s.apiKeyExpiryFromProjectPolicy(ctx, req.ProjectID, expiresAt)
	if err != nil {
		return nil, err
	}

	key := &domain.APIKey{
		ProjectID:            req.ProjectID,
		OrgID:                req.OrgID,
		Name:                 req.Name,
		KeyHash:              hashAPIKey(rawKey),
		KeyPrefix:            rawKey[:domain.APIKeyPrefixLen],
		Scopes:               req.Scopes,
		ExpiresAt:            expiresAt,
		EnvironmentID:        req.EnvironmentID,
		RotationIntervalDays: req.RotationIntervalDays,
		RotationWebhookURL:   req.RotationWebhookURL,
	}
	if rotationIntervalConfigured {
		nr := time.Now().Add(time.Duration(*req.RotationIntervalDays) * 24 * time.Hour)
		key.NextRotationAt = &nr
	}
	var rotationWebhookSecretPlaintext string
	if req.RotationWebhookURL != "" {
		if s.encryptor == nil {
			return nil, huma.Error500InternalServerError("server not configured for rotation webhook signing: ENCRYPTION_KEY required")
		}
		secretBytes := make([]byte, 32)
		if _, err := rand.Read(secretBytes); err != nil {
			return nil, internalError("failed to generate rotation webhook secret", err)
		}
		rotationWebhookSecretPlaintext = "whsec_" + hex.EncodeToString(secretBytes)
		ciphertext, err := s.encryptor.Encrypt([]byte(rotationWebhookSecretPlaintext))
		if err != nil {
			return nil, internalError("failed to encrypt rotation webhook secret", err)
		}
		key.RotationWebhookSecret = ciphertext
	}
	if err := s.apiKeyStore().CreateAPIKey(ctx, key); err != nil {
		return nil, internalError("failed to create api key", err)
	}
	s.apiKeyCache.Set(ctx, key)
	s.emitAuditEvent(auditContextWithProject(ctx, key.ProjectID), domain.AuditActionAPIKeyCreated, fieldAPIKey, key.ID, map[string]any{
		fieldName:                   key.Name,
		fieldKeyPrefix:              key.KeyPrefix,
		fieldScopes:                 key.Scopes,
		fieldExpiresAt:              key.ExpiresAt,
		fieldEnvironmentID:          key.EnvironmentID,
		"rotation_interval_days":    req.RotationIntervalDays,
		"rotation_webhook_url_host": urlHost(key.RotationWebhookURL),
	})
	return &CreateAPIKeyOutput{
		Body: CreateAPIKeyResponse{APIKey: *redactedAPIKey(key), Key: rawKey, RotationWebhookSecret: rotationWebhookSecretPlaintext},
	}, nil
}

// validateAPIKeyEnvironment refuses a key bound to an environment that does
// not exist in the key's project.
func (s *Server) validateAPIKeyEnvironment(ctx context.Context, projectID, environmentID string) error {
	if environmentID == "" {
		return nil
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	env, err := s.environmentStore().GetEnvironment(ctx, scope, environmentID)
	if err != nil {
		if errors.Is(err, store.ErrEnvironmentNotFound) {
			return huma.Error404NotFound("environment not found")
		}
		return internalError("failed to verify environment", err)
	}
	if env == nil || env.ID != environmentID || env.ProjectID != projectID {
		return huma.Error404NotFound("environment not found")
	}
	return nil
}

// validateEnvironmentKeyScopes refuses project-wide administrative scopes on an
// environment-bound key. Environment keys narrow access to one environment and
// must not hold the scopes that administer the whole project.
func validateEnvironmentKeyScopes(environmentID string, scopes []string) error {
	if environmentID == "" {
		return nil
	}
	for _, scope := range scopes {
		switch scope {
		case domain.PermissionAll, domain.PermissionAPIKeysManage, domain.PermissionRBACManage, domain.PermissionAuditRead, domain.PermissionProjectsManage, domain.PermissionUsageWrite:
			return huma.Error400BadRequest("scope " + scope + " is not allowed on an environment-bound key")
		}
	}
	return nil
}

func (s *Server) apiKeyExpiryFromProjectPolicy(ctx context.Context, projectID string, requested *time.Time) (*time.Time, error) {
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	quota, err := s.projectStore().GetProjectQuota(ctx, scope)
	if err != nil {
		return nil, internalError("failed to load project quota", fmt.Errorf("project %s: %w", projectID, err))
	}
	maxLifetimeDays := 0
	if quota != nil {
		maxLifetimeDays = quota.MaxKeyLifetimeDays
	}
	expiresAt, err := domain.ApplyAPIKeyLifetimePolicy(time.Now(), requested, maxLifetimeDays)
	if errors.Is(err, domain.ErrAPIKeyExpired) {
		return nil, huma.Error409Conflict(err.Error())
	}
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if requested == nil && maxLifetimeDays > 0 {
		slog.Info("api key expiry auto-capped by project max_key_lifetime_days",
			fieldProjectID, projectID, "max_days", min(maxLifetimeDays, maxAPIKeyDurationDays))
	}
	return expiresAt, nil
}

type ListAPIKeysInput struct {
	OrgID string `query:"organization_id"`
	// ExpiresWithinDays takes no organization_id: the store lists the keys of one project by their end.
	ExpiresWithinDays int    `query:"expires_within_days" doc:"Only the keys of the project that end within this many days, the first to end first, 100 at most"`
	Limit             string `query:"limit"`
	Cursor            string `query:"cursor"`
}
type ListAPIKeysOutput struct{ Body Page[APIKey] }

func (s *Server) handleListAPIKeys(ctx context.Context, input *ListAPIKeysInput) (*ListAPIKeysOutput, error) {
	if input.ExpiresWithinDays != 0 {
		return s.listExpiringAPIKeys(ctx, input)
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	keys, restoreRLS, err := s.listAPIKeys(ctx, input.OrgID, limit+1, cursor)
	if err != nil {
		return nil, err
	}
	defer restoreRLS()
	keys = filterAPIKeysForEnvironment(ctx, keys)
	s.emitAuditEvent(ctx, domain.AuditActionAPIKeyListRead, fieldAPIKey, "", map[string]any{
		fieldCount: len(keys),
		auditOrgID: input.OrgID,
	})
	return &ListAPIKeysOutput{Body: paginatedResult(redactedAPIKeys(keys), limit, func(k APIKey) string { return rowCursor(k.CreatedAt, k.ID) })}, nil
}

// listAPIKeys reads the keys of the organization, or of the caller's project
// when none is named. An organization list reads under organization-wide row
// security; the caller runs the returned restore when its request is done.
func (s *Server) listAPIKeys(ctx context.Context, orgID string, limit int, cursor *domain.PageCursor) ([]domain.APIKey, func(), error) {
	if orgID == "" {
		keys, err := s.listProjectAPIKeys(ctx, limit, cursor)
		return keys, func() {}, err
	}
	if err := s.requireOrgAPIKeyListAccess(ctx, orgID); err != nil {
		return nil, nil, err
	}
	if err := s.requireInternalProjectInOrg(ctx, orgID); err != nil {
		return nil, nil, err
	}
	listCtx, restoreRLS, err := s.useOrgWideAPIKeyListContext(ctx)
	if err != nil {
		return nil, nil, internalError("failed to initialize org api key list context", err)
	}
	keys, err := s.apiKeyStore().ListAPIKeysByOrg(listCtx, orgID, limit, cursor)
	if err != nil {
		restoreRLS()
		return nil, nil, internalError("failed to list api keys", err)
	}
	return keys, restoreRLS, nil
}

func (s *Server) listProjectAPIKeys(ctx context.Context, limit int, cursor *domain.PageCursor) ([]domain.APIKey, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	keys, err := s.apiKeyStore().ListAPIKeysByProjectScoped(ctx, scope, limit, cursor)
	if err != nil {
		return nil, internalError("failed to list api keys", err)
	}
	return keys, nil
}

const maxExpiringWithinDays = 365

// listExpiringAPIKeys is the list of the project's keys that end soon. A key without an end is not in it.
func (s *Server) listExpiringAPIKeys(ctx context.Context, input *ListAPIKeysInput) (*ListAPIKeysOutput, error) {
	if input.ExpiresWithinDays < 1 || input.ExpiresWithinDays > maxExpiringWithinDays {
		return nil, huma.Error400BadRequest(fmt.Sprintf("expires_within_days must be between 1 and %d", maxExpiringWithinDays))
	}
	if input.OrgID != "" || input.Cursor != "" {
		return nil, huma.Error400BadRequest("expires_within_days takes no organization_id and no cursor")
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	keys, err := s.apiKeyStore().ListAPIKeysExpiringSoon(ctx, projectID, input.ExpiresWithinDays)
	if err != nil {
		return nil, internalError("failed to list api keys", err)
	}
	keys = slices.DeleteFunc(filterAPIKeysForEnvironment(ctx, keys), func(key domain.APIKey) bool { return key.ExpiresAt == nil })
	s.emitAuditEvent(ctx, domain.AuditActionAPIKeyListRead, fieldAPIKey, "", map[string]any{fieldCount: len(keys), auditOrgID: ""})
	page := wholeList(redactedAPIKeys(keys))
	return &ListAPIKeysOutput{Body: wholeList(page.Data)}, nil
}

type RevokeAPIKeyInput struct {
	KeyID string `path:"api_key_id"`
}

func apiKeyRevokedChannel(apiKeyID string) string {
	return "apikey:revoked:" + apiKeyID
}

func apiKeyExpiresChannel(apiKeyID string) string {
	return "apikey:expires:" + apiKeyID
}

//nolint:gocyclo,cyclop // Key revocation is auth code; the checks and the revocation stay in one place.
func (s *Server) handleRevokeAPIKey(ctx context.Context, input *RevokeAPIKeyInput) (*struct{}, error) {
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	key, err := ownedAPIKey(ctx, s.apiKeyStore(), scope, input.KeyID)
	if err != nil {
		return nil, err
	}
	if s.config != nil && s.config.GRPCEnabled && s.pubsub == nil {
		return nil, huma.Error503ServiceUnavailable("api key revocation unavailable: pubsub not configured")
	}
	alreadyRevoked := key.RevokedAt != nil
	cacheVersion := key.CacheVersion
	if !alreadyRevoked {
		if err := s.apiKeyStore().RevokeAPIKey(ctx, scope, input.KeyID); err != nil {
			return nil, lookupError(err, store.ErrAPIKeyNotFound, "api key not found or already revoked", "failed to revoke api key")
		}
		revoked, getErr := s.apiKeyStore().GetAPIKeyByID(ctx, scope, input.KeyID)
		cacheVersion = apiKeyCacheVersionAfterMutation(key.CacheVersion, revoked, getErr)
		slog.Info("api key revoked", "key_id", input.KeyID, "actor", actorFromContext(ctx), fieldProjectID, projectIDFromContext(ctx))
		s.emitAuditEvent(ctx, domain.AuditActionAPIKeyRevoked, fieldAPIKey, input.KeyID, nil)
	}
	// From here a 503 only asks for a retry of the steps below: the revocation stands.
	commitRequestTxOnServerError(ctx)
	// A revoked key must stop authenticating everywhere, so the cached entry has
	// to be cleared before success is reported. A retry of an already revoked
	// key clears it again, which is how a failed first attempt is finished.
	if err := s.apiKeyCache.InvalidateWithVersion(ctx, key.KeyHash, cacheVersion); err != nil {
		slog.Error("api key revoke: cache entry not cleared",
			"key_id", input.KeyID,
			fieldError, err,
		)
		return nil, huma.Error503ServiceUnavailable("api key revoked but its cached entry could not be cleared; retry the request")
	}

	// Broadcast revocation to all gRPC replicas so any worker streams authenticated
	// with this key are closed immediately.
	if s.pubsub != nil {
		revokeChannel := apiKeyRevokedChannel(input.KeyID)
		if pubErr := s.pubsub.Publish(ctx, revokeChannel, []byte(input.KeyID)); pubErr != nil {
			slog.Error("api key revoke: broadcast publish failed",
				"key_id", input.KeyID,
				fieldError, pubErr,
			)
			if s.config != nil && s.config.GRPCEnabled {
				return nil, huma.Error503ServiceUnavailable("api key revoked but active worker stream broadcast failed")
			}
		}
	}

	return noBody[struct{}]()
}

type RotateAPIKeyInput struct {
	KeyID string `path:"api_key_id"`
	Body  RotateAPIKeyRequest
}

// rotatedAPIKey is the key that a rotation made. Its value is shown this once.
type rotatedAPIKey struct {
	OldKeyID       string     `json:"old_key_id"`
	NewKeyID       string     `json:"new_key_id"`
	ProjectID      string     `json:"project_id"`
	Name           string     `json:"name"`
	Key            string     `json:"key" doc:"The new key. It is shown only here."`
	KeyPrefix      string     `json:"key_prefix"`
	Scopes         []string   `json:"scopes"`
	ExpiresAt      *time.Time `json:"expires_at"`
	CreatedAt      time.Time  `json:"created_at"`
	GraceExpiresAt time.Time  `json:"grace_expires_at" doc:"When the old key stops working"`
}

type RotateAPIKeyOutput struct{ Body rotatedAPIKey }

//nolint:gocognit,gocyclo,maintidx,cyclop // Key rotation is auth code; the checks, the new key and the grace period stay together.
func (s *Server) handleRotateAPIKey(ctx context.Context, input *RotateAPIKeyInput) (*RotateAPIKeyOutput, error) {
	req := input.Body
	if req.GracePeriodSecs <= 0 {
		req.GracePeriodSecs = defaultGraceSecs
	}
	if req.GracePeriodSecs > maxGraceSecs {
		return nil, errGraceTooLong
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	oldKey, err := ownedAPIKey(ctx, s.apiKeyStore(), scope, input.KeyID)
	if err != nil {
		return nil, err
	}
	if len(oldKey.Scopes) == 0 {
		return nil, huma.Error400BadRequest("api key has no scopes; create a new key")
	}
	if err := s.validateCallerCanGrantPermissions(ctx, oldKey.Scopes); err != nil {
		return nil, err
	}
	// A rotation hands the caller a new secret with the old key's reach.
	if oldKey.OrgID != "" {
		if err := s.organizations().CanCreateKey(ctx, accessActor(ctx), oldKey.ProjectID, oldKey.OrgID); err != nil {
			return nil, accessError(err)
		}
	}
	if oldKey.RevokedAt != nil {
		return nil, huma.Error409Conflict("api key is already revoked")
	}
	if oldKey.ReplacedByKeyID != "" {
		return nil, huma.Error409Conflict("api key already has a replacement")
	}
	if s.config != nil && s.config.GRPCEnabled && s.pubsub == nil {
		return nil, huma.Error503ServiceUnavailable("api key rotation unavailable: pubsub not configured")
	}
	rawKey, err := generateAPIKey()
	if err != nil {
		return nil, internalError("failed to generate api key", err)
	}
	expiresAt, err := s.apiKeyExpiryFromProjectPolicy(ctx, oldKey.ProjectID, oldKey.ExpiresAt)
	if err != nil {
		return nil, err
	}
	newKey := &domain.APIKey{
		ProjectID:             oldKey.ProjectID,
		OrgID:                 oldKey.OrgID,
		Name:                  oldKey.Name + " (rotated)",
		KeyHash:               hashAPIKey(rawKey),
		KeyPrefix:             rawKey[:domain.APIKeyPrefixLen],
		Scopes:                oldKey.Scopes,
		ExpiresAt:             expiresAt,
		EnvironmentID:         oldKey.EnvironmentID,
		RotationIntervalDays:  oldKey.RotationIntervalDays,
		RotationWebhookURL:    oldKey.RotationWebhookURL,
		RotationWebhookSecret: oldKey.RotationWebhookSecret,
	}
	if oldKey.RotationIntervalDays != nil && *oldKey.RotationIntervalDays > 0 {
		nr := time.Now().Add(time.Duration(*oldKey.RotationIntervalDays) * 24 * time.Hour)
		newKey.NextRotationAt = &nr
	}
	graceExpiresAt := time.Now().Add(time.Duration(req.GracePeriodSecs) * time.Second)
	// Create the replacement key and mark the old key rotated atomically. A
	// single transaction means a failure rolls back the new key instead of
	// leaving an orphaned, active, non-revoked key row behind.
	if err := s.apiKeyStore().CreateRotatedAPIKeyScoped(ctx, scope, oldKey.ID, newKey, graceExpiresAt); err != nil {
		if errors.Is(err, store.ErrAPIKeyNotFound) {
			return nil, huma.Error404NotFound("api key not found")
		}
		if errors.Is(err, store.ErrAPIKeyNotRotatable) {
			return nil, huma.Error409Conflict("api key was revoked or rotated by another request")
		}
		return nil, internalError("failed to rotate api key", err)
	}
	rotatedOldKey, getErr := s.apiKeyStore().GetAPIKeyByID(ctx, scope, oldKey.ID)
	oldKeyVersion := apiKeyCacheVersionAfterMutation(oldKey.CacheVersion, rotatedOldKey, getErr)
	// The shared cache hears of the rotation once it has committed. Told before, it refuses the
	// row that every other request still reads, and keeps refusing it when the rotation rolls back.
	cacheRotation := func(ctx context.Context) {
		s.apiKeyCache.Set(ctx, newKey)
		if err := s.apiKeyCache.InvalidateWithVersion(ctx, oldKey.KeyHash, oldKeyVersion); err != nil {
			// The old key stays valid for its grace period regardless, and the new raw
			// key is only returned here, so this is logged, not refused. The relay clears
			// the entry from the outbox row the rotation committed.
			slog.Error("api key rotate: old key cache entry not cleared",
				"key_id", oldKey.ID,
				fieldError, err,
			)
		}
	}
	if !registerTxCompletionHooks(ctx, cacheRotation, nil) {
		cacheRotation(ctx)
	}
	if s.pubsub != nil && oldKey.ID != "" {
		expireChannel := apiKeyExpiresChannel(oldKey.ID)
		if pubErr := s.pubsub.Publish(ctx, expireChannel, []byte(graceExpiresAt.UTC().Format(time.RFC3339Nano))); pubErr != nil {
			slog.Error("api key rotation expiry broadcast failed",
				"key_id", oldKey.ID,
				fieldError, pubErr,
			)
			if s.config != nil && s.config.GRPCEnabled {
				return nil, huma.Error503ServiceUnavailable("api key rotated but active worker stream expiry broadcast failed")
			}
		}
	}
	auditDetails := map[string]any{
		"new_key_id":        newKey.ID,
		fieldGraceExpiresAt: graceExpiresAt,
		"grace_period_secs": req.GracePeriodSecs,
	}
	s.emitAuditEvent(ctx, domain.AuditActionAPIKeyRotated, fieldAPIKey, input.KeyID, auditDetails)

	return &RotateAPIKeyOutput{Body: rotatedAPIKey{
		OldKeyID:       oldKey.ID,
		NewKeyID:       newKey.ID,
		ProjectID:      newKey.ProjectID,
		Name:           newKey.Name,
		Key:            rawKey,
		KeyPrefix:      newKey.KeyPrefix,
		Scopes:         newKey.Scopes,
		ExpiresAt:      newKey.ExpiresAt,
		CreatedAt:      newKey.CreatedAt,
		GraceExpiresAt: graceExpiresAt,
	}}, nil
}

// requireOrgAPIKeyListAccess admits the listing of an organization's keys: the
// management secret, a key of the organization, or one of its owners or admins.
func (s *Server) requireOrgAPIKeyListAccess(ctx context.Context, orgID string) error {
	if orgID == "" {
		return nil
	}
	if isInternalCaller(ctx) {
		return nil
	}
	if environmentIDFromContext(ctx) != "" {
		return huma.Error403Forbidden("listing organization api keys requires a project-wide key")
	}
	if actor := accessActor(ctx); actor.Kind == access.KindUser {
		if err := s.organizations().CanManage(ctx, actor, orgID, domain.PermissionAPIKeysManage); err != nil {
			return accessError(err)
		}
		return nil
	}
	if callerOrg := orgIDFromContext(ctx); callerOrg == "" || callerOrg != orgID {
		return huma.Error403Forbidden("organization_id does not match authenticated organization")
	}
	return nil
}

// requireAPIKeyList guards GET /v2/api-keys. A person listing an
// organization's keys is admitted by their organization role, with or without a
// role in the project; every other listing needs api-keys:manage there.
func (s *Server) requireAPIKeyList(next http.Handler) http.Handler {
	withPermission := s.requirePermission(domain.PermissionAPIKeysManage)(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		orgID := r.URL.Query().Get(fieldOrgID)
		if orgID == "" || accessActor(r.Context()).Kind != access.KindUser {
			withPermission.ServeHTTP(w, r)
			return
		}
		if err := s.organizations().CanManage(r.Context(), accessActor(r.Context()), orgID, domain.PermissionAPIKeysManage); err != nil {
			respondAccessError(w, r, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// useOrgWideAPIKeyListContext lifts the row level security project for the
// organization's key list. It returns the context to read it under and the
// restore to run afterwards.
func (s *Server) useOrgWideAPIKeyListContext(ctx context.Context) (context.Context, func(), error) {
	// A read has no transaction to change; its scope is widened for this list.
	if wide, ok := store.ContextAcrossProjects(ctx); ok {
		return wide, func() {}, nil
	}
	setter, ok := s.store.(ProjectContextSetter)
	if !ok {
		return ctx, func() {}, nil
	}
	projectID := projectIDFromContext(ctx)
	if err := setter.EnterPlatformScope(ctx); err != nil {
		return ctx, nil, err
	}
	return ctx, func() {
		if projectID != "" {
			if err := setter.SetProjectContext(ctx, projectID); err != nil {
				slog.Warn("failed to restore project RLS context after org api key list", fieldProjectID, projectID, fieldError, err)
			}
		}
	}, nil
}

func filterAPIKeysForEnvironment(ctx context.Context, keys []domain.APIKey) []domain.APIKey {
	callerEnv := environmentIDFromContext(ctx)
	if callerEnv == "" {
		return keys
	}
	filtered := keys[:0]
	for i := range keys {
		key := &keys[i]
		if key.EnvironmentID == callerEnv {
			filtered = append(filtered, *key)
		}
	}
	return filtered
}

func apiKeyCacheVersionAfterMutation(currentVersion int64, refreshed *domain.APIKey, refreshErr error) int64 {
	fallbackVersion := currentVersion + 1
	if refreshErr != nil {
		return fallbackVersion
	}
	if refreshed == nil {
		return fallbackVersion
	}
	if refreshed.CacheVersion <= 0 {
		return fallbackVersion
	}
	return refreshed.CacheVersion
}
