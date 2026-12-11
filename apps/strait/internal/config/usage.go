package config

import (
	"errors"

	"strait/internal/domain"
)

// validateUsageConfig fails start on a bad usage limit value or enforcement mode, naming
// the key at fault, so no limit is applied from a half-valid config.
func validateUsageConfig(cfg *Config) error {
	if _, err := domain.ParseUsageMode(cfg.UsageEnforcement); err != nil {
		return usageConfigError("USAGE_ENFORCEMENT", err)
	}
	if _, err := domain.ParseUsageLimits(cfg.UsageLimits); err != nil {
		return usageConfigError("USAGE_LIMITS", err)
	}
	return nil
}

func usageConfigError(field string, err error) error {
	if cfgErr, ok := errors.AsType[*domain.ConfigError](err); ok {
		return &domain.ConfigError{Field: field, Message: cfgErr.Field + ": " + cfgErr.Message}
	}
	return &domain.ConfigError{Field: field, Message: err.Error()}
}

// UsageLimitsConfig parses UsageLimits. Config load already validated it, so an error
// here means a Config built by hand.
//
//nolint:gocritic // a value receiver, as every Config method: a Config printed by value must still be redacted
func (c Config) UsageLimitsConfig() (*domain.UsageLimits, error) {
	return domain.ParseUsageLimits(c.UsageLimits)
}
