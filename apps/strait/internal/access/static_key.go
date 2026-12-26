package access

import (
	"context"
	"crypto"
)

// StaticKey is the one key of an issuer whose key set cannot be fetched safely. Whatever key a token names, only a
// signature of this one passes.
type StaticKey struct{ Public crypto.PublicKey }

// Key returns the key.
func (k StaticKey) Key(context.Context, string) (crypto.PublicKey, error) { return k.Public, nil }

// Close does nothing.
func (StaticKey) Close() {}
