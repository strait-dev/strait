package insights

import (
	"context"
	"errors"
	"fmt"
)

// AnomalyConfigResponse is the API response for anomaly config queries.
type AnomalyConfigResponse struct {
	WarningThreshold  float64 `json:"warning_threshold"`
	CriticalThreshold float64 `json:"critical_threshold"`
	MinAmountMicroUSD int64   `json:"min_amount_microusd" doc:"What a day's amount must reach to raise an alert, in micro-dollars. Zero means no floor."`
}

// ErrAnomalyConfigInvalid marks a threshold or floor the caller must fix rather
// than a store failure.
var ErrAnomalyConfigInvalid = errors.New("invalid anomaly config")

// Service detects cost anomalies for one org and reads and writes the org's
// anomaly config.
type Service struct {
	store Store
}

// NewService returns a service over store, or nil when store is nil.
func NewService(store Store) *Service {
	if store == nil {
		return nil
	}
	return &Service{store: store}
}

// ConfigFor returns the detector config for an org: the defaults, with what the
// org set replacing them. On an error it returns the defaults with it.
func (s *Service) ConfigFor(ctx context.Context, orgID string) (AnomalyConfig, error) {
	cfg := DefaultAnomalyConfig()
	stored, ok, err := s.store.GetAnomalySettings(ctx, orgID)
	if err != nil {
		return cfg, err
	}
	if ok {
		if stored.WarningThreshold > 0 {
			cfg.WarningThreshold = stored.WarningThreshold
		}
		if stored.CriticalThreshold > 0 {
			cfg.CriticalThreshold = stored.CriticalThreshold
		}
		cfg.MinAmountMicroUSD = stored.MinAmountMicroUSD
	}
	return cfg, nil
}

// DetectAnomalies runs detection for one org with its config.
func (s *Service) DetectAnomalies(ctx context.Context, orgID string) ([]AnomalyAlert, error) {
	cfg, err := s.ConfigFor(ctx, orgID)
	if err != nil {
		return nil, fmt.Errorf("loading anomaly config: %w", err)
	}
	return NewAnomalyDetectorWithConfig(s.store, cfg).DetectAnomalies(ctx, []string{orgID})
}

// GetAnomalyConfig returns the org's config, or the defaults.
func (s *Service) GetAnomalyConfig(ctx context.Context, orgID string) (*AnomalyConfigResponse, error) {
	cfg, err := s.ConfigFor(ctx, orgID)
	if err != nil {
		return nil, fmt.Errorf("getting anomaly config: %w", err)
	}
	return &AnomalyConfigResponse{
		WarningThreshold:  cfg.WarningThreshold,
		CriticalThreshold: cfg.CriticalThreshold,
		MinAmountMicroUSD: cfg.MinAmountMicroUSD,
	}, nil
}

// SetAnomalyConfig validates and stores the org's config. A nil floor keeps the one the
// org has.
func (s *Service) SetAnomalyConfig(ctx context.Context, orgID string, warning, critical float64, minAmountMicroUSD *int64) error {
	if warning <= 1.0 {
		return fmt.Errorf("%w: warning_threshold must be greater than 1.0", ErrAnomalyConfigInvalid)
	}
	if critical <= warning {
		return fmt.Errorf("%w: critical_threshold must be greater than warning_threshold", ErrAnomalyConfigInvalid)
	}
	if minAmountMicroUSD != nil && (*minAmountMicroUSD < 0 || *minAmountMicroUSD > MaxAnomalyMinAmountMicroUSD) {
		return fmt.Errorf("%w: min_amount_microusd must be between 0 and %d", ErrAnomalyConfigInvalid, MaxAnomalyMinAmountMicroUSD)
	}
	return s.store.SetAnomalySettings(ctx, orgID, warning, critical, minAmountMicroUSD)
}
