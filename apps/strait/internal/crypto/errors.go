package crypto

import "errors"

// Typed failures of signing and verification. Callers match them with
// errors.Is; each has one meaning so a receiver can tell a stale request from
// a forged one without parsing text.
var (
	// ErrMissingSecret means a signing secret was empty or unset. Sign and
	// verify both refuse an empty secret: an unset secret never signs a request
	// silently and never authenticates one.
	ErrMissingSecret = errors.New("crypto: signing secret is missing")
	// ErrMissingHeader means the signature or timestamp header was absent.
	ErrMissingHeader = errors.New("crypto: signature header is missing")
	// ErrMalformedHeader means a signature or timestamp header was present but
	// not in the accepted form (unknown version prefix, wrong length, upper-case
	// or non-hex digits, a timestamp that is not a decimal unix-seconds number).
	ErrMalformedHeader = errors.New("crypto: signature header is malformed")
	// ErrStale means the timestamp lies outside the tolerance in either
	// direction.
	ErrStale = errors.New("crypto: signature timestamp is outside the tolerance")
	// ErrBadSignature means the signature did not match. A wrong secret, a
	// changed body, and a changed timestamp all return it, so a caller cannot
	// learn which part was wrong.
	ErrBadSignature = errors.New("crypto: signature does not match")
	// ErrUnsupportedAlgorithm means an inbound event-source scheme name is not
	// one of the supported schemes.
	ErrUnsupportedAlgorithm = errors.New("crypto: unsupported signature algorithm")
	// ErrNilRequest means a request to sign was nil.
	ErrNilRequest = errors.New("crypto: request is nil")
)
