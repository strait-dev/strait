package store

import (
	"crypto/aes"
	"crypto/cipher"
	stdhkdf "crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"golang.org/x/crypto/hkdf"

	"strait/internal/crypto"
)

// Encryption with the application key, for the store's own columns that are not
// sealed with a data key.

func (q *Queries) secretKey() ([]byte, error) {
	return deriveSecretKey(q.secretEncryptionKey)
}

func deriveSecretKey(secretEncryptionKey string) ([]byte, error) {
	if secretEncryptionKey == "" {
		return nil, errors.New("secret encryption key is not configured")
	}

	hkdfReader := hkdf.New(sha256.New, []byte(secretEncryptionKey), []byte("secret-store-encryption"), nil)
	derived := make([]byte, 32)
	if _, err := io.ReadFull(hkdfReader, derived); err != nil {
		return nil, fmt.Errorf("hkdf derive secret key: %w", err)
	}
	return derived, nil
}

// secretKeyLegacy returns the old SHA-256 derived key for backward-compatible
// decryption of secrets encrypted before the HKDF migration.
func deriveSecretKeyLegacy(secretEncryptionKey string) ([]byte, error) {
	if secretEncryptionKey == "" {
		return nil, errors.New("secret encryption key is not configured")
	}

	sum := sha256.Sum256([]byte(secretEncryptionKey))
	return sum[:], nil
}

func (q *Queries) secretEncryptionKeyCandidates() []string {
	if q.secretEncryptionKey == "" {
		return nil
	}
	candidates := []string{q.secretEncryptionKey}
	seen := map[string]struct{}{q.secretEncryptionKey: {}}
	for _, key := range q.oldSecretEncryptionKeys {
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		candidates = append(candidates, key)
	}
	return candidates
}

func (q *Queries) secretEncryptor() (*crypto.KeyRotator, error) {
	if q.secretEncryptionKey == "" {
		return nil, errors.New("secret encryption key is not configured")
	}
	return crypto.NewKeyRotatorFromStrings(q.secretEncryptionKey, q.oldSecretEncryptionKeys...)
}

// decryptSecretWithFallback tries the HKDF-derived key first, then falls back
// to old primary keys and legacy SHA-256 derivation for pre-migration secrets.
//
//nolint:gocognit // The keys are tried in one fixed order, which has to read as one list.
func (q *Queries) decryptSecretWithFallback(ciphertext string) (string, error) {
	var firstErr error
	for i, candidate := range q.secretEncryptionKeyCandidates() {
		primaryKey, err := deriveSecretKey(candidate)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}

		plaintext, err := decryptSecret(ciphertext, primaryKey)
		if err == nil {
			if i > 0 {
				slog.Warn("decrypted secret using old encryption key; re-encrypt to use primary key")
			}
			return plaintext, nil
		}
		if firstErr == nil {
			firstErr = err
		}

		legacyKey, legacyErr := deriveSecretKeyLegacy(candidate)
		if legacyErr != nil {
			continue
		}

		plaintext, legacyErr = decryptSecret(ciphertext, legacyKey)
		if legacyErr == nil {
			slog.Warn("decrypted secret using legacy SHA-256 key; re-encrypt to use HKDF-derived key")
			return plaintext, nil
		}
	}

	if firstErr != nil {
		return "", firstErr
	}
	return "", errors.New("secret encryption key is not configured")
}

func encryptSecret(plaintext string, key []byte) (string, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("encrypt secret: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("encrypt secret: %w", err)
	}

	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("encrypt secret: %w", err)
	}

	ciphertext := gcm.Seal(nil, nonce, []byte(plaintext), nil)
	payload := make([]byte, 0, len(nonce)+len(ciphertext))
	payload = append(payload, nonce...)
	payload = append(payload, ciphertext...)

	return hex.EncodeToString(payload), nil
}

func decryptSecret(ciphertext string, key []byte) (string, error) {
	raw, err := hex.DecodeString(ciphertext)
	if err != nil {
		return "", fmt.Errorf("decrypt secret: %w", err)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("decrypt secret: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("decrypt secret: %w", err)
	}

	nonceSize := gcm.NonceSize()
	if len(raw) < nonceSize {
		return "", errors.New("decrypt secret: ciphertext too short")
	}

	nonce := raw[:nonceSize]
	encrypted := raw[nonceSize:]
	plaintext, err := gcm.Open(nil, nonce, encrypted, nil)
	if err != nil {
		return "", fmt.Errorf("decrypt secret: %w", err)
	}

	return string(plaintext), nil
}

// purposeKey derives from the application key the key of one use of it, which purpose names. A purpose that holds the
// id of a project makes a value that does not open once it is copied to another project.
func purposeKey(applicationKey, purpose string) ([]byte, error) {
	if applicationKey == "" {
		return nil, errNoSecretEncryptionKey
	}
	key, err := stdhkdf.Key(sha256.New, []byte(applicationKey), nil, purpose, crypto.DataKeySize)
	if err != nil {
		return nil, fmt.Errorf("derive a secret key: %w", err)
	}
	return key, nil
}

var errNoSecretEncryptionKey = errors.New("secret encryption key is not configured")

func encryptFor(applicationKey, purpose string, secret crypto.Secret) (string, error) {
	key, err := purposeKey(applicationKey, purpose)
	if err != nil {
		return "", err
	}
	plain := secret.Reveal()
	defer clear(plain)
	return encryptSecret(string(plain), key)
}

// decryptFor opens what encryptFor stored under the purpose with any of the application keys, the current one first.
func decryptFor(applicationKeys []string, purpose, stored string) (crypto.Secret, error) {
	lastErr := errNoSecretEncryptionKey
	for _, applicationKey := range applicationKeys {
		key, err := purposeKey(applicationKey, purpose)
		if err != nil {
			return crypto.Secret{}, err
		}
		plain, err := decryptSecret(stored, key)
		if err == nil {
			return crypto.NewSecretString(plain), nil
		}
		lastErr = err
	}
	return crypto.Secret{}, lastErr
}
