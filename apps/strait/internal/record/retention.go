package record

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// MinRetentionDays is the shortest time a Record entry is kept. A shorter
// setting is raised to it.
const MinRetentionDays = domain.MinRecordRetentionDays

// ErrRetentionOutOfRange means a retention setting is neither zero, which keeps
// every entry, nor between MinRetentionDays and domain.MaxAuditRetentionDays.
var ErrRetentionOutOfRange = fmt.Errorf("retention must be 0 (keep forever) or between %d and %d days",
	MinRetentionDays, domain.MaxAuditRetentionDays)

// ValidateRetentionDays checks a retention setting before it is stored.
func ValidateRetentionDays(days int) error {
	if days == 0 || (days >= MinRetentionDays && days <= domain.MaxAuditRetentionDays) {
		return nil
	}
	return ErrRetentionOutOfRange
}

// RetentionDays is how long a project's entries are kept, zero to keep every
// entry. defaultDays is the shortest window of the deployment: a project can
// keep entries longer than it and never shorter, and a default of zero or less
// keeps everything.
func RetentionDays(setting domain.RecordRetention, defaultDays int) int {
	if setting.Forever || defaultDays <= 0 {
		return 0
	}
	return min(max(setting.Days, defaultDays, MinRetentionDays), domain.MaxAuditRetentionDays)
}

// RetentionSettings reads a project's Record retention setting.
type RetentionSettings interface {
	GetRecordRetention(ctx context.Context, scope store.ProjectScope) (domain.RecordRetention, error)
}

// RetentionStore removes the oldest entries of a chain.
type RetentionStore interface {
	ListRecordChains(ctx context.Context, system store.SystemScope) ([]store.RecordChain, error)
	TrimRecordChain(ctx context.Context, chain store.RecordChain, cutoff time.Time) (store.RecordTrim, error)
	DatabaseTime(ctx context.Context) (time.Time, error)
}

var (
	_ RetentionSettings = (*store.Queries)(nil)
	_ RetentionStore    = (*store.Queries)(nil)
)

// Retention trims every chain past its retention.
type Retention struct {
	store       RetentionStore
	settings    RetentionSettings
	defaultDays int
}

// NewRetention returns the retention job. defaultDays is the shortest window,
// applied to the platform chain as it is; zero or less turns the job off.
func NewRetention(s RetentionStore, settings RetentionSettings, defaultDays int) *Retention {
	return &Retention{store: s, settings: settings, defaultDays: defaultDays}
}

// Run trims each chain once and returns the number of entries removed. A chain
// that fails is reported and does not stop the others.
func (r *Retention) Run(ctx context.Context) (int64, error) {
	if r.defaultDays <= 0 {
		return 0, nil
	}
	chains, err := r.store.ListRecordChains(ctx, store.NewSystemScope("record-retention"))
	if err != nil {
		return 0, fmt.Errorf("record retention: %w", err)
	}
	// The window is counted on the database clock, so a process whose clock is
	// off trims nothing early.
	now, err := r.store.DatabaseTime(ctx)
	if err != nil {
		return 0, fmt.Errorf("record retention: %w", err)
	}
	var (
		removed  int64
		failures []error
	)
	for _, chain := range chains {
		if err := ctx.Err(); err != nil {
			return removed, errors.Join(append(failures, err)...)
		}
		days, err := r.daysFor(ctx, chain.ProjectID())
		if err != nil {
			failures = append(failures, fmt.Errorf("project %q: %w", chain.ProjectID(), err))
			continue
		}
		if days == 0 {
			continue
		}
		trim, err := r.store.TrimRecordChain(ctx, chain, now.UTC().AddDate(0, 0, -days))
		if err != nil {
			failures = append(failures, fmt.Errorf("project %q: %w", chain.ProjectID(), err))
			continue
		}
		if trim.Deleted > 0 {
			slog.Info("trimmed record entries past retention",
				"project_id", chain.ProjectID(), "deleted", trim.Deleted, "anchor_seq", trim.AnchorSeq)
		}
		removed += trim.Deleted
	}
	if len(failures) > 0 {
		return removed, fmt.Errorf("record retention: %w", errors.Join(failures...))
	}
	return removed, nil
}

// daysFor is the retention that applies to a chain, zero to keep every entry.
func (r *Retention) daysFor(ctx context.Context, projectID string) (int, error) {
	var setting domain.RecordRetention
	if projectID != "" {
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			return 0, fmt.Errorf("read retention setting: %w", err)
		}
		if setting, err = r.settings.GetRecordRetention(ctx, scope); err != nil {
			return 0, fmt.Errorf("read retention setting: %w", err)
		}
	}
	return RetentionDays(setting, r.defaultDays), nil
}
