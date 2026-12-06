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
		if len(cfg.KMSEnvironmentKeyIDs) > 0 {
			return keyProviderUnusedError("KMS_ENVIRONMENT_KEY_IDS")
		}
		return nil
	case crypto.KMSKeyProviderName:
		if strings.TrimSpace(cfg.KMSKeyID) == "" {
			return &domain.ConfigError{
				Field:   "KMS_KEY_ID",
				Message: "is required when KEY_PROVIDER is " + crypto.KMSKeyProviderName,
			}
		}
		_, err := cfg.KMSKeys()
		return err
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

// KMSKeys returns the KMS keys of the aws-kms key provider.
func (c Config) KMSKeys() (crypto.KMSKeys, error) {
	keys := crypto.KMSKeys{
		Default:       strings.TrimSpace(c.KMSKeyID),
		ByEnvironment: make(map[string]string, len(c.KMSEnvironmentKeyIDs)),
	}
	for _, entry := range c.KMSEnvironmentKeyIDs {
		if strings.TrimSpace(entry) == "" {
			continue
		}
		environment, key, found := strings.Cut(entry, "=")
		environment, key = strings.TrimSpace(environment), strings.TrimSpace(key)
		if !found || environment == "" || key == "" {
			return crypto.KMSKeys{}, &domain.ConfigError{
				Field:   "KMS_ENVIRONMENT_KEY_IDS",
				Message: fmt.Sprintf("entry %q is not environment_id=key_id", entry),
			}
		}
		if _, ok := keys.ByEnvironment[environment]; ok {
			return crypto.KMSKeys{}, &domain.ConfigError{
				Field:   "KMS_ENVIRONMENT_KEY_IDS",
				Message: fmt.Sprintf("environment %q is listed twice", environment),
			}
		}
		keys.ByEnvironment[environment] = key
	}
	return keys, nil
}
