package projects

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"strait/internal/crypto"
)

// sealedMagic starts every encoded envelope. The last byte is the format
// version.
var sealedMagic = []byte{'S', 'L', 'D', 1}

const (
	sealedNonceSize = 12
	sealedTagSize   = 16
)

// Sealed is one encrypted value: the data key that encrypted it, wrapped by a
// key store, and the ciphertext. It holds nothing that opens it, so it is safe
// to store. Its encoded form is what a "_sealed" column holds.
//
//nolint:recvcheck // Unmarshal needs a pointer receiver; the rest take values.
type Sealed struct {
	// Provider names the key provider that wrapped the data key.
	Provider string
	// KeyID names the wrapping key.
	KeyID string
	// KeyVersion names the version of the wrapping key used.
	KeyVersion string
	// WrappedKey is the encrypted data key.
	WrappedKey []byte
	// Nonce is the AES-GCM nonce of Ciphertext.
	Nonce []byte
	// Ciphertext is the encrypted value with its authentication tag.
	Ciphertext []byte
}

// MarshalBinary encodes the envelope. Every field is length-delimited and the
// ciphertext takes the rest, so one byte string decodes to at most one envelope.
func (s Sealed) MarshalBinary() ([]byte, error) {
	if err := s.validate(); err != nil {
		return nil, err
	}
	out := append([]byte(nil), s.header()...)
	out = append(out, s.Nonce...)
	return append(out, s.Ciphertext...), nil
}

// UnmarshalBinary decodes an envelope written by MarshalBinary. It returns
// ErrSealedInvalid for anything else, including values encrypted directly with
// the application key.
func (s *Sealed) UnmarshalBinary(data []byte) error {
	rest, ok := bytes.CutPrefix(data, sealedMagic)
	if !ok {
		return fmt.Errorf("%w: not a sealed envelope", ErrSealedInvalid)
	}
	var fields [4][]byte
	for i := range fields {
		if len(rest) < 2 {
			return fmt.Errorf("%w: truncated", ErrSealedInvalid)
		}
		n := int(binary.BigEndian.Uint16(rest))
		rest = rest[2:]
		if n > len(rest) {
			return fmt.Errorf("%w: truncated", ErrSealedInvalid)
		}
		fields[i], rest = rest[:n], rest[n:]
	}
	if len(rest) < sealedNonceSize+sealedTagSize {
		return fmt.Errorf("%w: truncated", ErrSealedInvalid)
	}
	decoded := Sealed{
		Provider:   string(fields[0]),
		KeyID:      string(fields[1]),
		KeyVersion: string(fields[2]),
		WrappedKey: append([]byte(nil), fields[3]...),
		Nonce:      append([]byte(nil), rest[:sealedNonceSize]...),
		Ciphertext: append([]byte(nil), rest[sealedNonceSize:]...),
	}
	if err := decoded.validate(); err != nil {
		return err
	}
	*s = decoded
	return nil
}

// ParseSealed decodes an envelope written by MarshalBinary.
func ParseSealed(data []byte) (Sealed, error) {
	var s Sealed
	if err := s.UnmarshalBinary(data); err != nil {
		return Sealed{}, err
	}
	return s, nil
}

func (s Sealed) validate() error {
	for _, n := range []int{len(s.Provider), len(s.KeyID), len(s.KeyVersion), len(s.WrappedKey)} {
		if n == 0 || n > math.MaxUint16 {
			return fmt.Errorf("%w: missing or oversized field", ErrSealedInvalid)
		}
	}
	if len(s.Nonce) != sealedNonceSize || len(s.Ciphertext) < sealedTagSize {
		return fmt.Errorf("%w: bad nonce or ciphertext", ErrSealedInvalid)
	}
	return nil
}

// header encodes everything about the envelope except the nonce and ciphertext.
func (s Sealed) header() []byte {
	out := append([]byte(nil), sealedMagic...)
	for _, field := range [][]byte{[]byte(s.Provider), []byte(s.KeyID), []byte(s.KeyVersion), s.WrappedKey} {
		out = binary.BigEndian.AppendUint16(out, uint16(len(field))) //nolint:gosec // validate bounds every field.
		out = append(out, field...)
	}
	return out
}

// binding is the additional authenticated data of the ciphertext: the header and
// the scope. A change to either makes Open fail.
func (s Sealed) binding(scope crypto.KeyScope) []byte {
	return append(s.header(), scope.Binding()...)
}
