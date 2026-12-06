package insights

import (
	"context"
	"fmt"
)

// AnomalyConfigResponse is the API response for anomaly threshold queries.
type AnomalyConfigResponse struct {
	WarningThreshold  float64 `json:"warning_threshold"`
	CriticalThreshold float64 `json:"critical_threshold"`
}

// Service detects cost anomalies for one org and reads and writes the org's
// thresholds.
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

// ConfigFor returns the detector config for an org: the defaults, with the
// org's thresholds replacing the warning and critical multiples when set.
func (s *Service) ConfigFor(ctx context.Context, orgID string) (AnomalyConfig, error) {
	cfg := DefaultAnomalyConfig()
	warning, critical, ok, err := s.store.GetAnomalyThresholds(ctx, orgID)
	if err != nil {
		return cfg, err
	}
	if ok {
		if warning > 0 {
			cfg.WarningThreshold = warning
		}
		if critical > 0 {
			cfg.CriticalThreshold = critical
		}
		cfg.HighThreshold = 0
	}
	return cfg, nil
}

// DetectAnomalies runs detection for one org with its thresholds.
func (s *Service) DetectAnomalies(ctx context.Context, orgID string) ([]AnomalyAlert, error) {
	cfg, err := s.ConfigFor(ctx, orgID)
	if err != nil {
		return nil, fmt.Errorf("loading anomaly thresholds: %w", err)
	}
	return NewAnomalyDetectorWithConfig(s.store, cfg).DetectAnomalies(ctx, []string{orgID})
}

// GetAnomalyConfig returns the org's thresholds, or the defaults.
func (s *Service) GetAnomalyConfig(ctx context.Context, orgID string) (*AnomalyConfigResponse, error) {
	cfg, err := s.ConfigFor(ctx, orgID)
	if err != nil {
		return nil, fmt.Errorf("getting anomaly config: %w", err)
	}
	return &AnomalyConfigResponse{WarningThreshold: cfg.WarningThreshold, CriticalThreshold: cfg.CriticalThreshold}, nil
}

// SetAnomalyConfig validates and stores the org's thresholds.
func (s *Service) SetAnomalyConfig(ctx context.Context, orgID string, warning, critical float64) error {
	if warning <= 1.0 {
		return fmt.Errorf("warning_threshold must be greater than 1.0")
	}
	if critical <= warning {
		return fmt.Errorf("critical_threshold must be greater than warning_threshold")
	}
	return s.store.SetAnomalyThresholds(ctx, orgID, warning, critical)
}
