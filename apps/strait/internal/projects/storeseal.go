package projects

import (
	"context"
	"fmt"

	"strait/internal/crypto"
	"strait/internal/store"
)

var _ store.ValueSealer = StoreSealer{}

// StoreSealer gives the store the Sealer: the store keeps envelopes, and only
// this package knows how to make or open one.
type StoreSealer struct {
	sealer *Sealer
}

// NewStoreSealer returns the sealer the store writes its sealed columns with.
func NewStoreSealer(sealer *Sealer) StoreSealer {
	return StoreSealer{sealer: sealer}
}

// SealValue implements store.ValueSealer.
func (s StoreSealer) SealValue(ctx context.Context, scope Scope, plain []byte) (envelope []byte, keyID string, err error) {
	sealed, err := s.sealer.Seal(ctx, scope, plain)
	if err != nil {
		return nil, "", err
	}
	envelope, err = sealed.MarshalBinary()
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrSealUnavailable, err)
	}
	return envelope, sealed.KeyVersion, nil
}

// OpenValue implements store.ValueSealer.
func (s StoreSealer) OpenValue(ctx context.Context, scope Scope, envelope []byte) ([]byte, error) {
	sealed, err := ParseSealed(envelope)
	if err != nil {
		return nil, err
	}
	return s.sealer.Open(ctx, scope, sealed)
}

// OpenValues implements store.ValueSealer.
func (s StoreSealer) OpenValues(ctx context.Context, scope Scope, envelopes [][]byte) ([][]byte, error) {
	sealed := make([]Sealed, len(envelopes))
	for i, envelope := range envelopes {
		parsed, err := ParseSealed(envelope)
		if err != nil {
			return nil, &crypto.BatchError{Index: i, Err: err}
		}
		sealed[i] = parsed
	}
	return s.sealer.OpenAll(ctx, scope, sealed)
}
