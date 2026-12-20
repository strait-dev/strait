package scheduler

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/publicid"
	"strait/internal/store"
)

// Automatic rotation of API keys: the replacement is delivered to the key's
// webhook before the old key is marked rotated.

// rotatedKeyGracePeriod is how long the replaced key keeps working.
const rotatedKeyGracePeriod = 24 * time.Hour

// AutoRotateAPIKeysStore is what automatic API key rotation reads and writes.
type AutoRotateAPIKeysStore interface {
	ClaimAPIKeysDueRotation(ctx context.Context, system store.SystemScope, earlierLock int64, limit int) ([]domain.APIKey, error)
	GetProjectQuota(ctx context.Context, scope store.ProjectScope) (*store.ProjectQuota, error)
	StartAPIKeyRotation(ctx context.Context, scope store.ProjectScope, oldKeyID string, newKey *domain.APIKey) error
	FinishAPIKeyRotation(ctx context.Context, scope store.ProjectScope, oldKeyID, newKeyID string, graceExpiresAt time.Time, entry domain.AuditEvent) error
	AbandonAPIKeyRotation(ctx context.Context, scope store.ProjectScope, oldKeyID, newKeyID string) error
	DisableAPIKeyAutoRotation(ctx context.Context, id string) error
}

// SecretDecryptor decrypts at-rest secrets such as rotation webhook signing
// keys. The reaper uses it to sign outbound rotation webhooks.
type SecretDecryptor interface {
	Decrypt(ciphertext []byte) ([]byte, error)
}

// WithRotationSecretDecryptor sets the decryptor used to recover at-rest
// rotation webhook signing secrets. When unset, rotation webhooks fail closed
// because the new API key can only be delivered over a signed request.
func (r *Reaper) WithRotationSecretDecryptor(d SecretDecryptor) *Reaper {
	r.rotationSecretDecryptor = d
	return r
}

// outboundGuard is the destination policy of the rotation webhooks the reaper
// sends.
func (r *Reaper) outboundGuard() httputil.Guard {
	return httputil.AllowPrivate(r.allowPrivateEndpoints)
}

// WithAllowPrivateEndpoints allows scheduler-originated webhooks to target
// private addresses. It is intended for explicitly configured self-hosted
// deployments and tests; production defaults to the SSRF-safe external policy.
func (r *Reaper) WithAllowPrivateEndpoints(allow bool) *Reaper {
	r.allowPrivateEndpoints = allow
	return r
}

const (
	// rotationBatch is how many keys one claim takes, and how many are rotated at once. One project has a
	// second key in a batch only when no other project waits.
	rotationBatch = 10
	// rotationPassBudget is how long a pass goes on claiming. The batch it has then is finished.
	rotationPassBudget = time.Minute
)

// rotationScope is what the rotation reads under: it rotates the keys of every project.
var rotationScope = store.NewSystemScope("api_key_rotation")

// autoRotateAPIKeys rotates the keys that are due. It waits for the endpoints of customers, so it is a job of
// its own and holds up no other work.
func (r *Reaper) autoRotateAPIKeys(ctx context.Context) {
	until := time.Now().Add(rotationPassBudget)
	for ctx.Err() == nil && time.Now().Before(until) {
		// Earlier releases rotate inside the run recovery, under its lock.
		keys, err := r.store.ClaimAPIKeysDueRotation(ctx, rotationScope, reaperAdvisoryLockID, rotationBatch)
		if err != nil {
			r.logger.Error("failed to claim api keys due rotation", "error", err)
			return
		}
		fanOut(ctx, rotationBatch, "rotate api key", len(keys), func(ctx context.Context, i int) { r.autoRotateAPIKey(ctx, keys[i]) })
		if len(keys) < rotationBatch {
			return
		}
	}
}

// autoRotateAPIKey rotates one claimed key. A key it leaves as it is comes up again when its claim runs out.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // API key rotation stays whole: the order of validate, create, deliver, mark and revoke is the guarantee
func (r *Reaper) autoRotateAPIKey(ctx context.Context, oldKey domain.APIKey) {
	if oldKey.RotationWebhookURL == "" {
		r.logger.Warn("skipping api key auto-rotation without rotation webhook", "key_id", oldKey.ID, "project_id", oldKey.ProjectID)
		if err := r.store.DisableAPIKeyAutoRotation(ctx, oldKey.ID); err != nil {
			r.logger.Error("failed to disable api key auto-rotation without webhook", "key_id", oldKey.ID, "project_id", oldKey.ProjectID, "error", err)
		}
		return
	}
	if _, err := r.rotationWebhookSigningSecret(oldKey.RotationWebhookSecret, oldKey.ID, oldKey.ProjectID); err != nil {
		r.logger.Warn(
			"skipping api key auto-rotation without a usable rotation webhook signing secret",
			"key_id", oldKey.ID,
			"project_id", oldKey.ProjectID,
			"error", err,
		)
		return
	}
	if err := r.outboundGuard().ValidateHTTPS(ctx, oldKey.RotationWebhookURL); err != nil {
		r.logger.Warn("skipping api key auto-rotation with invalid rotation webhook URL",
			"key_id", oldKey.ID,
			"project_id", oldKey.ProjectID,
			"url", httputil.RedactURLForLog(oldKey.RotationWebhookURL),
			"error", err,
		)
		return
	}

	scope, err := store.NewProjectScope(oldKey.ProjectID)
	if err != nil {
		r.logger.Error("skipping api key auto-rotation without a project", "key_id", oldKey.ID, "error", err)
		return
	}
	expiresAt, err := autoRotatedAPIKeyExpiry(ctx, r.store, scope, oldKey)
	if err != nil {
		r.logger.Warn("skipping api key auto-rotation that violates lifetime policy", "key_id", oldKey.ID, "project_id", oldKey.ProjectID, "error", err)
		return
	}

	// Generate new key material.
	rawBytes := make([]byte, 32)
	if _, err := rand.Read(rawBytes); err != nil {
		r.logger.Error("failed to generate random key for rotation", "key_id", oldKey.ID, "error", err)
		return
	}
	rawKey := "strait_" + hex.EncodeToString(rawBytes)

	newKey := &domain.APIKey{
		ID:                    domain.NewIDString(),
		ProjectID:             oldKey.ProjectID,
		OrgID:                 oldKey.OrgID,
		Name:                  oldKey.Name + " (auto-rotated)",
		KeyHash:               straitcrypto.HashAPIKey(rawKey),
		KeyPrefix:             rawKey[:domain.APIKeyPrefixLen],
		Scopes:                oldKey.Scopes,
		ExpiresAt:             expiresAt,
		EnvironmentID:         oldKey.EnvironmentID,
		RotationIntervalDays:  oldKey.RotationIntervalDays,
		RotationWebhookURL:    oldKey.RotationWebhookURL,
		RotationWebhookSecret: oldKey.RotationWebhookSecret,
	}
	// Set next_rotation_at for the new key.
	if oldKey.RotationIntervalDays != nil && *oldKey.RotationIntervalDays > 0 {
		nextRotation := time.Now().Add(time.Duration(*oldKey.RotationIntervalDays) * 24 * time.Hour)
		newKey.NextRotationAt = &nextRotation
	}

	graceExpiresAt := time.Now().Add(rotatedKeyGracePeriod)
	if err := r.store.StartAPIKeyRotation(ctx, scope, oldKey.ID, newKey); err != nil {
		r.logger.Error("failed to create auto-rotated api key before webhook delivery", "key_id", oldKey.ID, "new_key_id", newKey.ID, "error", err)
		return
	}

	if err := r.notifyRotationWebhook(
		ctx,
		oldKey.RotationWebhookURL,
		oldKey.RotationWebhookSecret,
		oldKey.ID,
		newKey.ID,
		rawKey,
		newKey.KeyPrefix,
		oldKey.ProjectID,
	); err != nil {
		r.logger.Warn(
			"rotation webhook notification failed; revoking undelivered new key and keeping old key active",
			"key_id", oldKey.ID,
			"new_key_id", newKey.ID,
			"error", err,
		)
		if revokeErr := r.store.AbandonAPIKeyRotation(ctx, scope, oldKey.ID, newKey.ID); revokeErr != nil {
			r.logger.Error("failed to revoke undelivered auto-rotated api key", "key_id", oldKey.ID, "new_key_id", newKey.ID, "error", revokeErr)
		}
		return
	}

	if err := finishRotation(ctx, r.store, scope, oldKey.ID, newKey.ID, graceExpiresAt); err != nil {
		r.logger.Error("failed to mark old api key rotated; revoking delivered replacement", "key_id", oldKey.ID, "new_key_id", newKey.ID, "error", err)
		if revokeErr := r.store.AbandonAPIKeyRotation(ctx, scope, oldKey.ID, newKey.ID); revokeErr != nil {
			r.logger.Error("failed to revoke auto-rotated api key after mark failure", "key_id", oldKey.ID, "new_key_id", newKey.ID, "error", revokeErr)
		}
		return
	}

	r.logger.Info("auto-rotated api key", "old_key_id", oldKey.ID, "new_key_id", newKey.ID)
}

// finishRotationWindow is how long finishRotation starts new tries. Other keys wait for it.
const finishRotationWindow = 20 * time.Second

// finishRotation puts the new key in the place of the old one together with the audit event that says so.
func finishRotation(ctx context.Context, keys AutoRotateAPIKeysStore, scope store.ProjectScope, oldKeyID, newKeyID string, graceExpiresAt time.Time) error {
	details, err := json.Marshal(map[string]any{
		"old_key_id":       oldKeyID,
		"new_key_id":       newKeyID,
		"grace_expires_at": graceExpiresAt,
	})
	if err != nil {
		return fmt.Errorf("encode audit details: %w", err)
	}
	entry := domain.AuditEvent{
		ProjectID:    scope.ProjectID(),
		ActorID:      "system",
		ActorType:    "system",
		Action:       "api_key.auto_rotated",
		ResourceType: "api_key",
		ResourceID:   oldKeyID,
		Details:      details,
	}
	// The customer has the new key by now, so a chain that another writer holds, or a database that is
	// away for a moment, is no reason to revoke it.
	until := time.Now().Add(finishRotationWindow)
	for waits := 0; ; waits++ {
		err := keys.FinishAPIKeyRotation(ctx, scope, oldKeyID, newKeyID, graceExpiresAt, entry)
		if !store.AuditWriteUnanswered(err) || !time.Now().Before(until) || !store.WaitAuditRetry(ctx, store.AuditRetryDelays, waits) {
			return err
		}
	}
}

func autoRotatedAPIKeyExpiry(ctx context.Context, rotateStore AutoRotateAPIKeysStore, scope store.ProjectScope, oldKey domain.APIKey) (*time.Time, error) {
	quota, err := rotateStore.GetProjectQuota(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("load project quota: %w", err)
	}
	maxLifetimeDays := 0
	if quota != nil {
		maxLifetimeDays = quota.MaxKeyLifetimeDays
	}
	return domain.ApplyAPIKeyLifetimePolicy(time.Now(), oldKey.ExpiresAt, maxLifetimeDays)
}

type apiKeyRotationWebhook struct {
	URL             string
	EncryptedSecret []byte
	OldKeyID        string
	NewKeyID        string
	NewKey          string
	NewKeyPrefix    string
	ProjectID       string
}

// body is what the endpoint receives. Outside of Strait every id has its prefix.
func (w *apiKeyRotationWebhook) body(now time.Time) []byte {
	payload, _ := json.Marshal(map[string]any{ //nolint:errchkjson // strings and a current time always marshal
		payloadEventKey:  "api_key.auto_rotated",
		"old_key_id":     publicid.Encode(domain.IDPrefixAPIKey, w.OldKeyID),
		"new_key_id":     publicid.Encode(domain.IDPrefixAPIKey, w.NewKeyID),
		"new_key":        w.NewKey,
		"new_key_prefix": w.NewKeyPrefix,
		"project_id":     publicid.Encode(domain.IDPrefixProject, w.ProjectID),
		"rotated_at":     now,
	})
	return payload
}

func (r *Reaper) notifyRotationWebhook(
	ctx context.Context,
	webhookURL string,
	encryptedSecret []byte,
	oldKeyID string,
	newKeyID string,
	newKey string,
	newKeyPrefix string,
	projectID string,
) error {
	return r.notifyRotationWebhookRequest(ctx, apiKeyRotationWebhook{
		URL:             webhookURL,
		EncryptedSecret: encryptedSecret,
		OldKeyID:        oldKeyID,
		NewKeyID:        newKeyID,
		NewKey:          newKey,
		NewKeyPrefix:    newKeyPrefix,
		ProjectID:       projectID,
	})
}

func (r *Reaper) notifyRotationWebhookRequest(ctx context.Context, webhook apiKeyRotationWebhook) error {
	logURL := httputil.RedactURLForLog(webhook.URL)
	if err := r.outboundGuard().ValidateHTTPS(ctx, webhook.URL); err != nil {
		r.logger.Warn("rotation webhook URL blocked", "url", logURL, "error", err)
		return err
	}

	payload := webhook.body(time.Now().UTC())

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhook.URL, bytes.NewReader(payload))
	if err != nil {
		r.logger.Error("failed to create rotation webhook request", "url", logURL, "error", err)
		return fmt.Errorf("create rotation webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Strait-Event", "api_key.auto_rotated")

	signingSecret, err := r.rotationWebhookSigningSecret(webhook.EncryptedSecret, webhook.OldKeyID, webhook.ProjectID)
	if err != nil {
		return err
	}
	deliveryID := publicid.Encode(domain.IDPrefixWebhookDelivery, domain.NewIDString())
	timestamp := strconv.FormatInt(time.Now().UTC().Unix(), 10)
	if err := straitcrypto.SignWebhookRequest(req, signingSecret, payload, deliveryID, timestamp); err != nil {
		return fmt.Errorf("sign rotation webhook request: %w", err)
	}

	client := r.rotationWebhookClientForRequest()
	requestClient := *client
	requestClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	resp, err := requestClient.Do(req)
	if err != nil {
		safeErr := httputil.SanitizeHTTPClientError(err)
		r.logger.Warn("rotation webhook notification failed", "url", logURL, "error", safeErr)
		return fmt.Errorf("send rotation webhook: %s", safeErr)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= http.StatusMultipleChoices {
		r.logger.Warn("rotation webhook returned non-success", "url", logURL, "status", resp.StatusCode)
		return fmt.Errorf("rotation webhook returned status %d", resp.StatusCode)
	}

	return nil
}

func (r *Reaper) rotationWebhookClientForRequest() *http.Client {
	if r.rotationWebhookClient != nil {
		return r.rotationWebhookClient
	}
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: httputil.NewExternalTransport(r.outboundGuard()),
	}
}

func (r *Reaper) rotationWebhookSigningSecret(encryptedSecret []byte, oldKeyID, projectID string) ([]byte, error) {
	if len(encryptedSecret) == 0 {
		return nil, fmt.Errorf("api key %s in project %s has no rotation webhook signing secret", oldKeyID, projectID)
	}
	if r.rotationSecretDecryptor == nil {
		return nil, fmt.Errorf("rotation webhook signing secret decryptor is not configured for api key %s in project %s", oldKeyID, projectID)
	}
	plaintext, err := r.rotationSecretDecryptor.Decrypt(encryptedSecret)
	if err != nil {
		return nil, fmt.Errorf("decrypt rotation webhook signing secret for api key %s in project %s: %w", oldKeyID, projectID, err)
	}
	if len(plaintext) == 0 {
		return nil, fmt.Errorf("rotation webhook signing secret is empty for api key %s in project %s", oldKeyID, projectID)
	}
	return canonicalRotationWebhookSecret(plaintext), nil
}

func canonicalRotationWebhookSecret(plaintext []byte) []byte {
	if bytes.HasPrefix(plaintext, []byte("whsec_")) {
		return plaintext
	}
	out := make([]byte, len("whsec_")+hex.EncodedLen(len(plaintext)))
	copy(out, "whsec_")
	hex.Encode(out[len("whsec_"):], plaintext)
	return out
}
