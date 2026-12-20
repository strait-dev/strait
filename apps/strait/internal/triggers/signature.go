package triggers

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/domain"
)

const (
	algorithmHMACSHA256   = "hmac-sha256"
	algorithmGitHubSHA256 = "github-sha256"
	algorithmStripeV1     = "stripe-v1"

	// stripeReplayWindow covers both halves of the 300 second tolerance of a stripe-v1 timestamp.
	stripeReplayWindow = 10 * time.Minute
)

// Signatures checks the signature of an event source.
type Signatures struct {
	// Decrypt opens the stored secret.
	Decrypt func(encrypted []byte) ([]byte, error)
	// Validate checks the header against the payload and returns what names the signature whatever its form
	// (webhook.ValidateSignatureForReplay).
	Validate func(algorithm, secret string, payload []byte, header string) (material string, err error)
}

// verify returns the key of the replay claim of a valid signature, empty for a source without one. A source that names
// only a part of a signature takes nothing: who set it up wanted the check.
func (s Signatures) verify(source *domain.EventSource, payload json.RawMessage, header func(string) string) (string, error) {
	signed, err := isSigned(source)
	if err != nil || !signed {
		return "", err
	}
	value := ""
	if header != nil {
		value = header(source.SignatureHeader)
	}
	if value == "" {
		return "", ErrSignatureMissing
	}
	secret, err := s.Decrypt(source.SignatureSecretEnc)
	if err != nil {
		return "", fmt.Errorf("open the signature secret of event source %s: %w", source.ID, err)
	}
	material, err := s.Validate(source.SignatureAlgorithm, string(secret), payload, value)
	if err != nil {
		slog.Warn("event source signature refused", "source_id", source.ID, "error", err)
		return "", ErrSignatureInvalid
	}
	switch source.SignatureAlgorithm {
	case algorithmHMACSHA256, algorithmGitHubSHA256, algorithmStripeV1:
		return replayKey(source, material), nil
	default:
		return "", nil
	}
}

func isSigned(source *domain.EventSource) (bool, error) {
	parts := 0
	for _, set := range []bool{source.SignatureAlgorithm != "", source.SignatureHeader != "", len(source.SignatureSecretEnc) > 0} {
		if set {
			parts++
		}
	}
	if parts == 1 || parts == 2 {
		slog.Error("event source signature is misconfigured", "source_id", source.ID, "algorithm", source.SignatureAlgorithm)
		return false, ErrSignatureMisconfigured
	}
	return parts > 0, nil
}

// replayWindow is how long a signature is claimed. One without a timestamp has no freshness of its own, so its claim
// lasts as long as a dedupe key.
func replayWindow(algorithm string) time.Duration {
	if algorithm == algorithmStripeV1 {
		return stripeReplayWindow
	}
	return DedupeWindow
}

// replayKey is the idempotency key of the claim. Claims stored by an earlier server have the same form.
func replayKey(source *domain.EventSource, material string) string {
	const prefix = "event-source-signature:"
	sum := sha256.Sum256([]byte(prefix + source.ID + ":" + source.SignatureAlgorithm + ":" + material))
	return prefix + hex.EncodeToString(sum[:])
}
