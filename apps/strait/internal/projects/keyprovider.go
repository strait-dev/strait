package projects

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/crypto"
)

var (
	// ErrKMSRequired means the deployment requires AWS KMS and another key
	// provider is configured.
	ErrKMSRequired = errors.New("projects: this deployment requires the aws-kms key provider")
	// ErrUnknownKeyProvider means the configured kind names no adapter.
	ErrUnknownKeyProvider = errors.New("projects: unknown key provider")
)

// KeyProviderConfig selects and configures the key provider.
type KeyProviderConfig struct {
	// Kind is crypto.LocalKeyProviderName or crypto.KMSKeyProviderName.
	Kind string
	// RequireKMS refuses the local key.
	RequireKMS bool
	// LocalKey is the application key of the local provider, and
	// PreviousLocalKeys are the keys it replaced.
	LocalKey          crypto.Secret
	PreviousLocalKeys []crypto.Secret
	// KMSKeyID is the default key of the aws-kms provider. An environment may
	// name its own key.
	KMSKeyID string
}

// NewKeyProvider builds the configured adapter. The aws-kms adapter takes its
// region and credentials from the standard AWS configuration chain.
func NewKeyProvider(ctx context.Context, cfg KeyProviderConfig) (crypto.KeyProvider, error) {
	switch cfg.Kind {
	case crypto.LocalKeyProviderName:
		if cfg.RequireKMS {
			return nil, ErrKMSRequired
		}
		provider, err := crypto.NewLocalKeyProvider(cfg.LocalKey, cfg.PreviousLocalKeys...)
		if err != nil {
			return nil, fmt.Errorf("local key provider: %w", err)
		}
		return provider, nil
	case crypto.KMSKeyProviderName:
		client, err := crypto.NewKMSClient(ctx)
		if err != nil {
			return nil, fmt.Errorf("aws-kms key provider: %w", err)
		}
		provider, err := crypto.NewKMSKeyProvider(client, cfg.KMSKeyID)
		if err != nil {
			return nil, fmt.Errorf("aws-kms key provider: %w", err)
		}
		return provider, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownKeyProvider, cfg.Kind)
	}
}
