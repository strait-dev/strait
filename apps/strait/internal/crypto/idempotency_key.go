package crypto

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
)

const (
	// IdempotencyKeyPrefix starts every key IdempotencyKey returns.
	IdempotencyKeyPrefix = "ik_"
	idempotencyKeyBytes  = 16
	idempotencyKeyDomain = "strait.call.idempotency-key.v1"
)

// ErrIdempotencySubject is returned when the subject names neither a run nor an
// action, so a key derived from it would be shared by unrelated calls.
var ErrIdempotencySubject = errors.New("idempotency key: a run id or an action id is required")

// IdempotencySubject names the unit of work a call belongs to. It holds no
// attempt number on purpose: every attempt, fallback and redelivery of one run
// or action must carry the same key so customer code can dedupe on it.
type IdempotencySubject struct {
	ProjectID string
	RunID     string
	StepID    string
	ActionID  string
}

// IdempotencyKey derives the key sent with every call for one run or action.
//
// The key is a function of the subject alone. It must not depend on anything
// that can change while the work is open, such as a rotatable signing secret or
// a server key, because a changed key would let customer code run the same work
// twice. Requests are authenticated by their signature, not by the key.
func IdempotencyKey(subject IdempotencySubject) (string, error) {
	if subject.RunID == "" && subject.ActionID == "" {
		return "", ErrIdempotencySubject
	}

	hash := sha256.New()
	// Each part is length-prefixed so no two subjects share an input.
	for _, part := range []string{
		idempotencyKeyDomain,
		subject.ProjectID,
		subject.RunID,
		subject.StepID,
		subject.ActionID,
	} {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		hash.Write(size[:])
		hash.Write([]byte(part))
	}
	return IdempotencyKeyPrefix + hex.EncodeToString(hash.Sum(nil)[:idempotencyKeyBytes]), nil
}
