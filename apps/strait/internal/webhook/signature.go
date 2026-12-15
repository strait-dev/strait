package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"math"
	"strconv"
	"strings"
	"time"

	straitcrypto "strait/internal/crypto"
)

var timestampedHMACSeparator = []byte{'.'}

// ValidateSignature verifies the HMAC signature of a webhook body.
// Supported algorithms: "hmac-sha256", "stripe-v1", "github-sha256".
//
// An empty secret is refused with crypto.ErrMissingSecret for every algorithm,
// so a source whose secret decrypts to nothing cannot be satisfied by a
// signature made with an empty key. An unknown algorithm wraps
// crypto.ErrUnsupportedAlgorithm.
func ValidateSignature(algorithm, secret string, body []byte, headerValue string) error {
	_, err := ValidateSignatureForReplay(algorithm, secret, body, headerValue)
	return err
}

// ValidateSignatureForReplay verifies the signature and returns canonical
// material that names the verified signature independently of header ordering
// or ignored components. Callers that key replay protection on the signature
// use this material so adding an ignored component or reordering a valid header
// cannot claim a new replay key.
func ValidateSignatureForReplay(algorithm, secret string, body []byte, headerValue string) (string, error) {
	if secret == "" {
		return "", straitcrypto.ErrMissingSecret
	}
	switch algorithm {
	case "hmac-sha256":
		if err := validateHMACSHA256(secret, body, headerValue); err != nil {
			return "", err
		}
		return headerValue, nil
	case "stripe-v1":
		return validateStripeV1ReplayMaterial(time.Now(), secret, body, headerValue)
	case "github-sha256":
		if err := validateGitHubSHA256(secret, body, headerValue); err != nil {
			return "", err
		}
		return headerValue, nil
	default:
		return "", fmt.Errorf("%w: %s", straitcrypto.ErrUnsupportedAlgorithm, algorithm)
	}
}

// validateHMACSHA256 checks a standard sha256=<hex> HMAC signature.
func validateHMACSHA256(secret string, body []byte, headerValue string) error {
	expected, found := strings.CutPrefix(headerValue, "sha256=")
	if !found {
		return errors.New("invalid hmac-sha256 header format: missing sha256= prefix")
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)

	if !equalHMACHexString(expected, mac.Sum(nil)) {
		return errors.New("hmac-sha256 signature mismatch")
	}
	return nil
}

func equalHMACHexString(expected string, digest []byte) bool {
	const encodedSHA256Len = sha256.Size * 2
	if len(expected) != encodedSHA256Len || len(digest) != sha256.Size {
		return false
	}

	var encoded [encodedSHA256Len]byte
	hex.Encode(encoded[:], digest)

	var result byte
	for i := range encoded {
		result |= encoded[i] ^ expected[i]
	}
	return subtle.ConstantTimeByteEq(result, 0) == 1
}

func hmacHexString(mac hash.Hash) string {
	var digest [sha256.Size]byte
	sum := mac.Sum(digest[:0])
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], sum)
	return string(out[:])
}

// validateStripeV1 verifies a Stripe webhook signature header.
// Header format: t=<timestamp>,v1=<hmac>
// Signed payload: <timestamp>.<body>
// Rejects signatures older than 5 minutes.
func validateStripeV1(secret string, body []byte, headerValue string) error {
	return validateStripeV1At(time.Now(), secret, body, headerValue)
}

// stripeV1ToleranceSecs is how far the signed timestamp may sit from the
// verifier's clock, in either direction, before the signature is rejected.
const stripeV1ToleranceSecs = 300

// validateStripeV1At is validateStripeV1 against an explicit verifier clock.
func validateStripeV1At(now time.Time, secret string, body []byte, headerValue string) error {
	_, err := validateStripeV1ReplayMaterial(now, secret, body, headerValue)
	return err
}

// validateStripeV1ReplayMaterial verifies a stripe-v1 header and returns the
// canonical setup of the timestamp and the matching v1 signature.
func validateStripeV1ReplayMaterial(now time.Time, secret string, body []byte, headerValue string) (string, error) {
	var ts string
	var signatures []string

	for part := range strings.SplitSeq(headerValue, ",") {
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		switch key {
		case "t":
			ts = value
		case "v1":
			signatures = append(signatures, value)
		}
	}

	if ts == "" || len(signatures) == 0 {
		return "", errors.New("invalid stripe-v1 header: missing t or v1 components")
	}

	// Check timestamp freshness (5-minute tolerance).
	tsInt, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return "", fmt.Errorf("invalid stripe-v1 timestamp: %w", err)
	}
	age := math.Abs(float64(now.Unix() - tsInt))
	if age > stripeV1ToleranceSecs {
		return "", fmt.Errorf("stripe-v1 timestamp too old: %ds", int(age))
	}

	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(ts))
	_, _ = mac.Write(timestampedHMACSeparator)
	_, _ = mac.Write(body)
	var digest [sha256.Size]byte
	sum := mac.Sum(digest[:0])

	for _, sig := range signatures {
		if equalHMACHexString(sig, sum) {
			return "t=" + ts + ",v1=" + sig, nil
		}
	}
	return "", errors.New("stripe-v1 signature mismatch")
}

// validateGitHubSHA256 checks a GitHub X-Hub-Signature-256 header (sha256=<hex>).
func validateGitHubSHA256(secret string, body []byte, headerValue string) error {
	return validateHMACSHA256(secret, body, headerValue)
}

// ComputeHMACSHA256 computes a HMAC-SHA256 signature and returns the hex digest.
func ComputeHMACSHA256(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hmacHexString(mac)
}

// ComputeTimestampedHMACSHA256 signs "timestamp.body" so receivers can reject
// stale replay attempts while still validating the exact delivered bytes.
func ComputeTimestampedHMACSHA256(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write(timestampedHMACSeparator)
	_, _ = mac.Write(body)
	return hmacHexString(mac)
}
