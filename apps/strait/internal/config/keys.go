package config

import (
	"fmt"
	"strings"

	"strait/internal/crypto"
	"strait/internal/domain"
)

// validateKeyProviderConfig fails start on an unusable key provider setting. A
// deployment that requires KMS never falls back to the local key, and KMS keys
// set next to the local provider are refused rather than silently unused.
func validateKeyProviderConfig(cfg *Config) error {
	switch cfg.KeyProvider {
	case "", crypto.LocalKeyProviderName:
		if cfg.KMSRequired {
			return &domain.ConfigError{
				Field:   "KEY_PROVIDER",
				Message: "must be " + crypto.KMSKeyProviderName + " when KMS_REQUIRED is true",
			}
		}
		if cfg.KMSKeyID != "" {
			return keyProviderUnusedError("KMS_KEY_ID")
		}
		return nil
	case crypto.KMSKeyProviderName:
		if strings.TrimSpace(cfg.KMSKeyID) == "" {
			return &domain.ConfigError{
				Field:   "KMS_KEY_ID",
				Message: "is required when KEY_PROVIDER is " + crypto.KMSKeyProviderName,
			}
		}
		return nil
	default:
		return &domain.ConfigError{
			Field: "KEY_PROVIDER",
			Message: fmt.Sprintf("must be %s or %s, got %q",
				crypto.LocalKeyProviderName, crypto.KMSKeyProviderName, cfg.KeyProvider),
		}
	}
}

func keyProviderUnusedError(field string) error {
	return &domain.ConfigError{
		Field:   field,
		Message: "is set but KEY_PROVIDER is not " + crypto.KMSKeyProviderName,
	}
}
