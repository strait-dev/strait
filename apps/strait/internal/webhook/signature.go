package webhook

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	straitcrypto "strait/internal/crypto"
)

var timestampedHMACSeparator = []byte{'.'}

// hmacScratch is the reusable state of the HMAC helpers. Its buffers live on
// the heap once per pool entry, so slices handed to the hash.Hash interface do
// not escape on every call.
type hmacScratch struct {
	hash  hash.Hash
	key   [sha256.BlockSize]byte
	pad   [sha256.BlockSize]byte
	inner [sha256.Size]byte
	outer [sha256.BlockSize + sha256.Size]byte
	stamp [sha256.BlockSize]byte
}

const (
	hmacIPadByte = 0x36
	hmacOPadByte = 0x5c
)

var hmacScratchPool = sync.Pool{New: func() any { return &hmacScratch{hash: sha256.New()} }}

func takeHMACScratch() *hmacScratch {
	s, ok := hmacScratchPool.Get().(*hmacScratch)
	if !ok {
		panic("webhook: HMAC scratch pool holds an unexpected value")
	}
	return s
}

// hmacBegin prepares the inner hash with a byte key.
func hmacBegin(key []byte) *hmacScratch {
	s := takeHMACScratch()
	clear(s.key[:])
	if len(key) > sha256.BlockSize {
		sum := sha256.Sum256(key)
		copy(s.key[:], sum[:])
	} else {
		copy(s.key[:], key)
	}
	return hmacWriteIPad(s)
}

// hmacBeginString prepares the inner hash with a string key without copying the
// key to a heap byte slice.
func hmacBeginString(secret string) *hmacScratch {
	s := takeHMACScratch()
	clear(s.key[:])
	if len(secret) > sha256.BlockSize {
		sum := sha256.Sum256([]byte(secret))
		copy(s.key[:], sum[:])
	} else {
		copy(s.key[:], secret)
	}
	return hmacWriteIPad(s)
}

func hmacWriteIPad(s *hmacScratch) *hmacScratch {
	for i := range s.key {
		s.pad[i] = s.key[i] ^ hmacIPadByte
	}
	s.hash.Reset()
	_, _ = s.hash.Write(s.pad[:])
	return s
}

// hmacEnd finishes the HMAC, returns the digest and releases the scratch.
func hmacEnd(s *hmacScratch) [sha256.Size]byte {
	s.hash.Sum(s.inner[:0])
	s.hash.Reset()
	for i := range s.key {
		s.pad[i] = s.key[i] ^ hmacOPadByte
	}
	copy(s.outer[:sha256.BlockSize], s.pad[:])
	copy(s.outer[sha256.BlockSize:], s.inner[:])
	sum := sha256.Sum256(s.outer[:])
	hmacScratchPool.Put(s)
	return sum
}

// hmacSHA256Sum computes HMAC-SHA256(secret, timestamp + "." + body when
// timestamped, otherwise body) without the allocations of crypto/hmac.
func hmacSHA256Sum(secret, timestamp string, timestamped bool, body []byte) [sha256.Size]byte {
	s := hmacBeginString(secret)
	if timestamped {
		writeHashString(s.hash, s, timestamp)
		_, _ = s.hash.Write(timestampedHMACSeparator)
	}
	if len(body) > 0 {
		_, _ = s.hash.Write(body)
	}
	return hmacEnd(s)
}

// writeHashString writes value to h using the scratch buffer, without
// converting it to a heap byte slice.
func writeHashString(h hash.Hash, scratch *hmacScratch, value string) {
	for value != "" {
		n := copy(scratch.stamp[:], value)
		_, _ = h.Write(scratch.stamp[:n])
		value = value[n:]
	}
}

// encodeTruncatedKey encodes the first half of the hex prefix of an HMAC sum.
func encodeTruncatedKey(prefix string, sum [sha256.Size]byte) string {
	rawLen := min(replayKeyHexLen/2, len(sum))
	var out [len(replayKeyPrefix) + replayKeyHexLen]byte
	copy(out[:], prefix)
	hex.Encode(out[len(prefix):], sum[:rawLen])
	return string(out[:])
}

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

	sum := hmacSHA256Sum(secret, "", false, body)
	if !equalHMACHexString(expected, sum[:]) {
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

func hmacHexString(sum [sha256.Size]byte) string {
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], sum[:])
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

	sum := hmacSHA256Sum(secret, ts, true, body)

	for _, sig := range signatures {
		if equalHMACHexString(sig, sum[:]) {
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
	return hmacHexString(hmacSHA256Sum(secret, "", false, body))
}

// ComputeTimestampedHMACSHA256 signs "timestamp.body" so receivers can reject
// stale replay attempts while still validating the exact delivered bytes.
func ComputeTimestampedHMACSHA256(secret, timestamp string, body []byte) string {
	return hmacHexString(hmacSHA256Sum(secret, timestamp, true, body))
}
