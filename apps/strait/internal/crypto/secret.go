package crypto

import (
	"fmt"
	"io"
	"log/slog"
)

// redacted is what every printed form of a secret shows.
const redacted = "[redacted]"

// Secret holds key material or a signing secret. Printing, formatting, JSON
// encoding and slog all show "[redacted]", so a Secret inside a logged struct,
// a wrapped error or a span attribute cannot leak. Reveal is the only way to
// read the bytes.
//
// The bytes sit behind a pointer on purpose: fmt does not call methods on a
// value it reaches through an unexported field, and prints only the address of
// a nested pointer.
type Secret struct {
	v *secretBytes
}

type secretBytes struct{ b []byte }

// NewSecret returns a Secret holding its own copy of b.
func NewSecret(b []byte) Secret {
	return Secret{v: &secretBytes{b: append([]byte(nil), b...)}}
}

// NewSecretString returns a Secret holding the bytes of s.
func NewSecretString(s string) Secret {
	return NewSecret([]byte(s))
}

// Reveal returns a copy of the secret bytes. Do not log or wrap the result.
func (s Secret) Reveal() []byte {
	if s.v == nil {
		return nil
	}
	return append([]byte(nil), s.v.b...)
}

// Len returns the number of secret bytes. The zero Secret has length 0.
func (s Secret) Len() int {
	if s.v == nil {
		return 0
	}
	return len(s.v.b)
}

// Destroy overwrites the secret with zeros. Every copy of the Secret shares the
// bytes, so all of them read as zeros afterwards.
func (s Secret) Destroy() {
	if s.v == nil {
		return
	}
	clear(s.v.b)
}

// String returns "[redacted]".
func (Secret) String() string { return redacted }

// GoString returns "[redacted]".
func (Secret) GoString() string { return redacted }

// Format writes "[redacted]" for every verb, including %x and %d, which would
// otherwise bypass String.
func (Secret) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

// MarshalText returns "[redacted]".
func (Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// MarshalJSON returns the JSON string "[redacted]".
func (Secret) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

// LogValue returns "[redacted]".
func (Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// The app-key ciphers keep an expanded key schedule in memory that a %+v would
// print, so they redact themselves the same way.

// Format writes "[redacted]" for every verb.
func (*Encryptor) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

// LogValue returns "[redacted]".
func (*Encryptor) LogValue() slog.Value { return slog.StringValue(redacted) }

// Format writes "[redacted]" for every verb.
func (*KeyRotator) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

// LogValue returns "[redacted]".
func (*KeyRotator) LogValue() slog.Value { return slog.StringValue(redacted) }
