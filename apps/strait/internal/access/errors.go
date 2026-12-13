package access

import (
	"errors"
	"fmt"
	"time"
)

// Typed failures of this package. Every refusal matches one of them with
// errors.Is. The credential failures (ErrKeyExpired, ErrKeyRevoked,
// ErrGraceExpired, ErrTokenInvalid) also match ErrUnauthenticated.
var (
	ErrUnauthenticated = errors.New("access: unauthenticated")
	ErrForbidden       = errors.New("access: forbidden")
	ErrKeyExpired      = errors.New("access: api key has expired")
	ErrKeyRevoked      = errors.New("access: api key has been revoked")
	ErrGraceExpired    = errors.New("access: api key rotation grace period has ended")
	ErrLockedOut       = errors.New("access: too many failed attempts")
	ErrTokenInvalid    = errors.New("access: token is invalid")
	// ErrUnavailable is a check that could not be made. The request is refused.
	ErrUnavailable = errors.New("access: check unavailable")
)

// DeniedError is one refusal. Reason is safe to show the caller.
type DeniedError struct {
	Kind   error
	Reason string
	// RetryAfter is set on ErrLockedOut.
	RetryAfter time.Duration
	cause      error
}

// Error returns the refusal and its cause for logs.
func (d *DeniedError) Error() string {
	if d.cause != nil {
		return fmt.Sprintf("%s: %s: %s", d.Kind, d.Reason, d.cause)
	}
	return fmt.Sprintf("%s: %s", d.Kind, d.Reason)
}

// Unwrap lets errors.Is match the kind, the class the kind belongs to, and the
// underlying cause.
func (d *DeniedError) Unwrap() []error {
	errs := []error{d.Kind}
	for _, credential := range []error{ErrKeyExpired, ErrKeyRevoked, ErrGraceExpired, ErrTokenInvalid} {
		if errors.Is(d.Kind, credential) {
			errs = append(errs, ErrUnauthenticated)
		}
	}
	if d.cause != nil {
		errs = append(errs, d.cause)
	}
	return errs
}

func deny(kind error, reason string) error {
	return &DeniedError{Kind: kind, Reason: reason}
}

func denyCause(kind error, reason string, cause error) error {
	return &DeniedError{Kind: kind, Reason: reason, cause: cause}
}

// Reason returns the message a refusal shows the caller, or fallback for an
// error that is not a DeniedError.
func Reason(err error, fallback string) string {
	if d, ok := errors.AsType[*DeniedError](err); ok {
		return d.Reason
	}
	return fallback
}
