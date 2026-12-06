package config

import (
	"errors"

	"strait/internal/domain"
	"strait/internal/usage"
)

// validateUsageConfig fails start on a bad usage limit value or enforcement mode, naming
// the key at fault, so no limit is applied from a half-valid config.
func validateUsageConfig(cfg *Config) error {
	if _, err := usage.ParseMode(cfg.UsageEnforcement); err != nil {
		return usageConfigError("USAGE_ENFORCEMENT", err)
	}
	if _, err := usage.ParseLimits(cfg.UsageLimits); err != nil {
		return usageConfigError("USAGE_LIMITS", err)
	}
	return nil
}

func usageConfigError(field string, err error) error {
	var cfgErr *usage.ConfigError
	if errors.As(err, &cfgErr) {
		return &domain.ConfigError{Field: field, Message: cfgErr.Key + ": " + cfgErr.Message}
	}
	return &domain.ConfigError{Field: field, Message: err.Error()}
}

// UsageLimitsConfig parses UsageLimits. Config load already validated it, so an error
// here means a Config built by hand.
func (c *Config) UsageLimitsConfig() (*usage.Limits, error) {
	return usage.ParseLimits(c.UsageLimits)
}
