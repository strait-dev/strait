package crypto

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// HiddenFieldKeySize is the length of a project's hidden-field hashing secret.
const HiddenFieldKeySize = 32

const (
	hiddenFieldDomain = "strait/hidden-field/v1"
	hiddenFieldPrefix = "hmac-sha256:"
)

// ErrHiddenFieldKey means the project's hidden-field secret is missing or too
// short.
var ErrHiddenFieldKey = errors.New("crypto: hidden field key must be at least 32 bytes")

// NewHiddenFieldKey returns a random per-project secret for HashHiddenField.
// Store it sealed: whoever holds it can test guesses against stored hashes.
func NewHiddenFieldKey() (Secret, error) {
	key := make([]byte, HiddenFieldKeySize)
	defer clear(key)
	if _, err := rand.Read(key); err != nil {
		return Secret{}, fmt.Errorf("generate hidden field key: %w", err)
	}
	return NewSecret(key), nil
}

// HashHiddenField returns the keyed hash that stands in for a hidden field
// value. Hidden values are often short (a PIN, a status, an amount), so a plain
// digest could be reversed by trying every value; without the project's secret
// this one cannot.
func HashHiddenField(projectKey Secret, value []byte) (string, error) {
	if projectKey.Len() < HiddenFieldKeySize {
		return "", ErrHiddenFieldKey
	}
	key := projectKey.Reveal()
	defer clear(key)
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(hiddenFieldDomain))
	_, _ = mac.Write([]byte{0})
	_, _ = mac.Write(value)
	return hiddenFieldPrefix + hex.EncodeToString(mac.Sum(nil)), nil
}
