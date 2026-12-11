package main

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	"github.com/samber/lo"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/projects"
)

// newSealer builds what seals secrets and connection tokens. The local provider
// derives its keys from SECRET_ENCRYPTION_KEY, which falls back to
// ENCRYPTION_KEY, and refuses to start on a key too short to derive from.
func newSealer(ctx context.Context, cfg *config.Config) (projects.StoreSealer, error) {
	provider, err := projects.NewKeyProvider(ctx, projects.KeyProviderConfig{
		Kind:       cmp.Or(cfg.KeyProvider, crypto.LocalKeyProviderName),
		RequireKMS: cfg.KMSRequired,
		LocalKey:   crypto.NewSecretString(cfg.SecretEncryptionKey),
		PreviousLocalKeys: lo.Map(cfg.EncryptionKeyOld, func(key string, _ int) crypto.Secret {
			return crypto.NewSecretString(key)
		}),
		KMSKeyID: strings.TrimSpace(cfg.KMSKeyID),
	})
	if err != nil {
		return projects.StoreSealer{}, fmt.Errorf("init key provider: %w", err)
	}
	return projects.NewStoreSealer(projects.NewSealer(provider)), nil //nolint:contextcheck // construction does no I/O on a caller context
}
