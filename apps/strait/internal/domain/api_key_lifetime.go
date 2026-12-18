package domain

import (
	"errors"
	"fmt"
	"time"
)

// MaxAPIKeyDurationDays caps API key lifetime settings at 100 years.
// time.Duration(days)*24*time.Hour overflows once days exceeds ~106,750.
const MaxAPIKeyDurationDays = 36500

// ErrAPIKeyExpired refuses a new key whose expiry has been reached, such as the
// replacement of a key that has expired.
var ErrAPIKeyExpired = errors.New("api key has expired; create a new key")

// ApplyAPIKeyLifetimePolicy is the expiry of a new key: the requested one, or the
// project's maximum when none is requested. A key that would never work is
// ErrAPIKeyExpired.
func ApplyAPIKeyLifetimePolicy(now time.Time, requested *time.Time, maxKeyLifetimeDays int) (*time.Time, error) {
	if requested != nil && !now.Before(*requested) {
		return nil, ErrAPIKeyExpired
	}
	expiresAt := requested
	if maxKeyLifetimeDays > 0 {
		effectiveMaxDays := min(maxKeyLifetimeDays, MaxAPIKeyDurationDays)
		maxExpiry := now.Add(time.Duration(effectiveMaxDays) * 24 * time.Hour)
		if expiresAt == nil {
			expiresAt = &maxExpiry
		} else if expiresAt.After(maxExpiry) {
			return nil, fmt.Errorf("expires_in_days exceeds project maximum of %d days", effectiveMaxDays)
		}
	}
	if expiresAt == nil {
		return nil, errors.New("expires_in_days is required when project max_key_lifetime_days is not configured")
	}
	return expiresAt, nil
}

// ExpiredAt reports whether the key's expiry has been reached at now. The
// instant of expires_at itself is already expired: a key is usable strictly
// before it.
func (k *APIKey) ExpiredAt(now time.Time) bool {
	return k.ExpiresAt != nil && !now.Before(*k.ExpiresAt)
}

// GraceEndedAt reports whether a rotated key's grace window has ended at now.
// The instant of grace_expires_at is already past the window: the old key is
// usable strictly before it.
func (k *APIKey) GraceEndedAt(now time.Time) bool {
	return k.GraceExpiresAt != nil && !now.Before(*k.GraceExpiresAt)
}

// KeyLifetime is whether a key still works at an instant and, if not, why.
type KeyLifetime string

const (
	KeyLive       KeyLifetime = ""
	KeyRevoked    KeyLifetime = "revoked"
	KeyExpired    KeyLifetime = "expired"
	KeyGraceEnded KeyLifetime = "rotation_grace_ended"
)

// LifetimeAt is the one rule for when a key stops, which every plane that accepts
// API keys asks. A revocation is reported before an expiry, and an expiry before
// an ended rotation grace.
func (k *APIKey) LifetimeAt(now time.Time) KeyLifetime {
	switch {
	case k.RevokedAt != nil:
		return KeyRevoked
	case k.ExpiredAt(now):
		return KeyExpired
	case k.GraceEndedAt(now):
		return KeyGraceEnded
	}
	return KeyLive
}
