package crypto

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

// WebhookTimestampTolerance is how far the signed timestamp may lie from the
// verifier's clock, in either direction, before VerifyWebhookSignature returns
// ErrStale. Signers and verifiers share this one value.
const WebhookTimestampTolerance = 300 * time.Second

const (
	webhookSignaturePrefix = "v1="
	webhookSignatureHexLen = sha256.Size * 2
)

// SigningSecrets holds the secrets a verifier accepts. Previous is accepted
// until PreviousValidUntil so a receiver keeps working while a sender rotates;
// the window is chosen by the caller (CRY-Q5: 24 hours, as for API keys). A
// zero PreviousValidUntil means the previous secret is not accepted.
type SigningSecrets struct {
	Current            Secret
	Previous           Secret
	PreviousValidUntil time.Time
}

// VerifyWebhookSignature checks the "v1=<hex>" header of a request that is not
// signed for a run: HMAC-SHA256 over the unix-seconds timestamp, a dot, and the
// exact body bytes. It is VerifyRequestSignature with no run ID.
func VerifyWebhookSignature(secrets SigningSecrets, timestamp string, body []byte, header string, now time.Time) error {
	return VerifyRequestSignature(secrets, timestamp, "", body, header, now)
}

// VerifyRequestSignature checks the "v1=<hex>" header that SignRequest makes. A
// call about a run (an HTTP job call or a worker assignment) is verified with
// that run's ID.
//
// It returns nil for a correct signature made with the current secret, or with
// the previous secret before PreviousValidUntil. Otherwise it returns one of
// ErrMissingSecret, ErrMissingHeader, ErrMalformedHeader, ErrStale or
// ErrBadSignature. A wrong secret and a changed body, timestamp or run ID all
// return ErrBadSignature.
//
// Verification cannot tell a replay from a first delivery: a valid signature
// is accepted again inside the tolerance. Receivers deduplicate on the delivery
// id header or the idempotency key.
func VerifyRequestSignature(secrets SigningSecrets, timestamp, runID string, body []byte, header string, now time.Time) error {
	if secrets.Current.Len() == 0 {
		return ErrMissingSecret
	}
	if header == "" || timestamp == "" {
		return ErrMissingHeader
	}
	sig, err := parseWebhookSignatureHeader(header)
	if err != nil {
		return err
	}
	signedAt, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return ErrMalformedHeader
	}
	tolerance := int64(WebhookTimestampTolerance / time.Second)
	nowUnix := now.Unix()
	// Compare without subtracting so a timestamp near the int64 limits cannot
	// wrap around into the accepted range.
	if signedAt > nowUnix+tolerance || signedAt < nowUnix-tolerance {
		return ErrStale
	}

	if requestMACMatches(secrets.Current.Reveal(), timestamp, runID, body, sig) {
		return nil
	}
	if secrets.Previous.Len() > 0 && now.Before(secrets.PreviousValidUntil) &&
		requestMACMatches(secrets.Previous.Reveal(), timestamp, runID, body, sig) {
		return nil
	}
	return ErrBadSignature
}

func parseWebhookSignatureHeader(header string) ([]byte, error) {
	encoded, ok := strings.CutPrefix(header, webhookSignaturePrefix)
	if !ok || len(encoded) != webhookSignatureHexLen {
		return nil, ErrMalformedHeader
	}
	for i := range len(encoded) {
		c := encoded[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return nil, ErrMalformedHeader
		}
	}
	sig, err := hex.DecodeString(encoded)
	if err != nil {
		return nil, ErrMalformedHeader
	}
	return sig, nil
}

func requestMACMatches(secret []byte, timestamp, runID string, body, sig []byte) bool {
	sum := requestMAC(secret, timestamp, runID, body)
	return ConstantTimeEqual(sum[:], sig)
}
