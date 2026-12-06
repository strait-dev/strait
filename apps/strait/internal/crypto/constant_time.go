package crypto

import "crypto/subtle"

// constantTimeCompare is the platform timing-safe primitive. It is a variable
// only so a test can observe that every comparison in this package goes
// through it.
var constantTimeCompare = subtle.ConstantTimeCompare

// ConstantTimeEqual reports whether a and b hold the same bytes, without
// leaking where they first differ. It is false for inputs of different length
// and false when either input is empty: subtle.ConstantTimeCompare treats two
// empty inputs as equal, which would let an unset secret authenticate a caller
// who sends nothing.
func ConstantTimeEqual(a, b []byte) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	return constantTimeCompare(a, b) == 1
}

// ConstantTimeEqualString is ConstantTimeEqual for string secrets.
func ConstantTimeEqualString(a, b string) bool {
	return ConstantTimeEqual([]byte(a), []byte(b))
}
