package store

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"golang.org/x/crypto/hkdf"

	"strait/internal/domain"
)

// DeriveAuditSigningKeyForEpoch derives a 32-byte HMAC signing key for a
// specific (project, epoch) pair from the internal secret using HKDF-SHA256.
// The epoch and project are mixed into the HKDF info parameter so every
// rotation produces a cryptographically independent key.
//
// The info parameter is deliberately a colon-separated literal rather than
// a structured encoding: both signer (resolveSigningKeyForEpoch bootstrap,
// RotateAuditSigningKey) and verifier (indirectly, via the stored key
// re-read) must derive identical bytes, and the simplest format that has
// shipped in prior releases is a stable choice. Project ids are UUIDs and
// cannot contain literal colons, so the historical collision concern does
// not apply at runtime.
func DeriveAuditSigningKeyForEpoch(secret, projectID string, epoch int) ([]byte, error) {
	if secret == "" {
		return nil, errors.New("audit signing key: secret is empty")
	}
	root, err := DeriveAuditSigningKey(secret)
	if err != nil {
		return nil, err
	}
	return DeriveAuditSigningKeyForEpochFromRoot(root, projectID, epoch)
}

func DeriveAuditSigningKeyForEpochFromRoot(root []byte, projectID string, epoch int) ([]byte, error) {
	if len(root) == 0 {
		return nil, errors.New("audit signing key: root key is empty")
	}
	info := fmt.Appendf(nil, "audit-event-signing:epoch:%d:project:%s", epoch, projectID)
	reader := hkdf.New(sha256.New, root, info, nil)
	key := make([]byte, 32)
	if _, err := io.ReadFull(reader, key); err != nil {
		return nil, fmt.Errorf("audit signing key: hkdf derive: %w", err)
	}
	return key, nil
}

// GetAuditSigningKey decrypts and returns the per-epoch HMAC signing key for
// (projectID, epoch). It returns (nil, nil) when no row exists.
func (q *Queries) GetAuditSigningKey(ctx context.Context, projectID string, epoch int) ([]byte, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetAuditSigningKey")
	defer span.End()

	material, err := q.getSigningKeyMaterial(ctx, projectID, epoch)
	if err != nil || material == nil {
		return nil, err
	}
	return q.openAuditSigningKey(material, projectID, epoch)
}

// getSigningKeyMaterial returns the stored, sealed signing key of (projectID, epoch), or nil
// when no row exists.
func (q *Queries) getSigningKeyMaterial(ctx context.Context, projectID string, epoch int) ([]byte, error) {
	var ciphertext []byte
	err := q.db.QueryRow(ctx, `
		SELECT key_material
		FROM audit_signing_keys
		WHERE project_id = $1 AND rotation_epoch = $2
	`, auditProjectKey(projectID), epoch).Scan(&ciphertext)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get audit signing key: %w", err)
	}
	return ciphertext, nil
}

// openAuditSigningKeyCached is openAuditSigningKey for a row that many appends read.
func (q *Queries) openAuditSigningKeyCached(material []byte, projectID string, epoch int) ([]byte, error) {
	if key, ok := q.auditSigningKeyCache.Get(projectID, epoch, material); ok {
		return key, nil
	}
	key, err := q.openAuditSigningKey(material, projectID, epoch)
	if err != nil {
		return nil, err
	}
	q.auditSigningKeyCache.Set(projectID, epoch, material, key)
	return key, nil
}

// openAuditSigningKey decrypts a stored signing key with the current or an old
// encryption key.
func (q *Queries) openAuditSigningKey(ciphertext []byte, projectID string, epoch int) ([]byte, error) {
	var firstErr error
	for i, candidate := range q.secretEncryptionKeyCandidates() {
		envelopeKey, keyErr := deriveSecretKey(candidate)
		if keyErr != nil {
			if firstErr == nil {
				firstErr = keyErr
			}
			continue
		}
		plaintext, decryptErr := decryptAuditKey(ciphertext, envelopeKey)
		if decryptErr == nil {
			if i > 0 {
				slog.Warn("decrypted audit signing key using old encryption key; rotate audit key to re-encrypt", "project_id", projectID, "epoch", epoch)
			}
			return plaintext, nil
		}
		if firstErr == nil {
			firstErr = decryptErr
		}
	}
	if firstErr != nil {
		return nil, fmt.Errorf("get audit signing key: decrypt: %w", firstErr)
	}
	return nil, errors.New("get audit signing key: envelope key: secret encryption key is not configured")
}

// storeAuditSigningKey encrypts and inserts the per-epoch HMAC signing
// key. Must be called inside the same transaction as the anchor insert
// so the key and anchor commit together. actorID is persisted on the
// row so the forensic trail of who triggered the rotation survives even
// if the corresponding audit.key_rotated chain event is lost.
func (q *Queries) storeAuditSigningKey(ctx context.Context, projectID string, epoch int, key []byte, actorID string) error {
	q = q.boundTo(projectID)
	envelopeKey, err := q.secretKey()
	if err != nil {
		return fmt.Errorf("store audit signing key: envelope key: %w", err)
	}
	ciphertext, err := encryptAuditKey(key, envelopeKey)
	if err != nil {
		return fmt.Errorf("store audit signing key: encrypt: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		INSERT INTO audit_signing_keys (project_id, rotation_epoch, key_material, created_by)
		VALUES ($1, $2, $3, NULLIF($4, ''))
	`, projectID, epoch, ciphertext, actorID); err != nil {
		return fmt.Errorf("store audit signing key: insert: %w", err)
	}
	return nil
}

// encryptAuditKey seals the 32-byte HMAC signing key with AES-256-GCM
// using the HKDF-derived envelope key. Output layout is nonce || ciphertext,
// matching the on-disk format used for job_secrets.
func encryptAuditKey(plaintext, envelopeKey []byte) ([]byte, error) {
	if len(envelopeKey) != 32 {
		return nil, fmt.Errorf("encrypt audit key: envelope key must be 32 bytes, got %d", len(envelopeKey))
	}
	block, err := aes.NewCipher(envelopeKey)
	if err != nil {
		return nil, fmt.Errorf("encrypt audit key: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("encrypt audit key: %w", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("encrypt audit key: nonce: %w", err)
	}
	sealed := gcm.Seal(nil, nonce, plaintext, nil)
	out := make([]byte, 0, len(nonce)+len(sealed))
	out = append(out, nonce...)
	out = append(out, sealed...)
	return out, nil
}

func decryptAuditKey(ciphertext, envelopeKey []byte) ([]byte, error) {
	block, err := aes.NewCipher(envelopeKey)
	if err != nil {
		return nil, fmt.Errorf("decrypt audit key: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("decrypt audit key: %w", err)
	}
	nonceSize := gcm.NonceSize()
	if len(ciphertext) < nonceSize {
		return nil, errors.New("decrypt audit key: ciphertext too short")
	}
	nonce := ciphertext[:nonceSize]
	encrypted := ciphertext[nonceSize:]
	plaintext, err := gcm.Open(nil, nonce, encrypted, nil)
	if err != nil {
		return nil, fmt.Errorf("decrypt audit key: %w", err)
	}
	return plaintext, nil
}

// RotateAuditSigningKey gives the project's chain a new signing key and appends
// an audit.key_rotated entry signed with it. Entries written before keep the key
// of their own epoch. The head lock orders rotations with appends, so one
// transaction changes the epoch at a time.
func (q *Queries) RotateAuditSigningKey(ctx context.Context, projectID, actorID string) (int, error) {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RotateAuditSigningKey")
	defer span.End()

	if projectID == "" {
		return 0, errors.New("rotate audit signing key: project id is empty")
	}
	if q.secretEncryptionKey == "" {
		return 0, errors.New("rotate audit signing key: secret encryption key is not configured")
	}

	var newEpoch int
	err := q.withTxInheritKeys(ctx, func(tx *Queries) error {
		head, err := tx.lockRecordHead(ctx, projectID)
		if err != nil {
			return err
		}
		newEpoch = head.keyEpoch + 1

		// Derived from the signing root: the encryption key only seals the stored
		// row and cannot produce signatures.
		newKey, err := DeriveAuditSigningKeyForEpochFromRoot(tx.auditSigningKey, projectID, newEpoch)
		if err != nil {
			return fmt.Errorf("derive new epoch key: %w", err)
		}
		if err := tx.storeAuditSigningKey(ctx, projectID, newEpoch, newKey, actorID); err != nil {
			return err
		}
		if _, err := tx.db.Exec(ctx, `UPDATE record_heads SET key_epoch = $2, updated_at = now() WHERE project_id = $1::uuid`,
			projectID, newEpoch); err != nil {
			return fmt.Errorf("move record head to the new epoch: %w", err)
		}
		details, err := json.Marshal(map[string]any{
			"previous_epoch": head.keyEpoch,
			"new_epoch":      newEpoch,
			"rotated_by":     actorID,
		})
		if err != nil {
			return fmt.Errorf("marshal details: %w", err)
		}
		return tx.AppendAuditEvents(ctx, &domain.AuditEvent{
			ProjectID:    projectID,
			ActorID:      actorID,
			ActorType:    "user",
			Action:       domain.AuditActionKeyRotated,
			ResourceType: "audit_signing_key",
			ResourceID:   fmt.Sprintf("epoch-%d", newEpoch),
			Details:      details,
		})
	})
	if err != nil {
		return 0, fmt.Errorf("rotate audit signing key: %w", err)
	}
	return newEpoch, nil
}
