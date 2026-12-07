package insights

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/usage"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SettingsStore holds the per-org anomaly thresholds and lists the orgs the
// monitor checks.
type SettingsStore interface {
	// GetAnomalyThresholds returns the org's warning and critical multiples.
	// ok is false when the org has no custom thresholds.
	GetAnomalyThresholds(ctx context.Context, orgID string) (warning, critical float64, ok bool, err error)
	SetAnomalyThresholds(ctx context.Context, orgID string, warning, critical float64) error
	// ListOrgIDsWithCost returns the orgs that recorded run or reported cost on or after since.
	ListOrgIDsWithCost(ctx context.Context, since time.Time) ([]string, error)
}

// Store is everything the anomaly monitor and service read and write.
type Store interface {
	CostReader
	SettingsStore
}

// PgStore implements Store on PostgreSQL. Cost reads go through the usage
// module's cost store; thresholds live in anomaly_settings.
type PgStore struct {
	*usage.CostPGStore
	pool *pgxpool.Pool
}

var _ Store = (*PgStore)(nil)

// NewPgStore returns the PostgreSQL store, or nil when pool is nil.
func NewPgStore(pool *pgxpool.Pool) *PgStore {
	if pool == nil {
		return nil
	}
	return &PgStore{CostPGStore: usage.NewCostPGStore(pool), pool: pool}
}

// GetAnomalyThresholds implements SettingsStore.
func (s *PgStore) GetAnomalyThresholds(ctx context.Context, orgID string) (float64, float64, bool, error) {
	var warning, critical float64
	err := s.pool.QueryRow(ctx, `
		SELECT warning_threshold, critical_threshold
		FROM anomaly_settings
		WHERE org_id = $1
	`, orgID).Scan(&warning, &critical)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, fmt.Errorf("getting anomaly thresholds: %w", err)
	}
	return warning, critical, true, nil
}

// SetAnomalyThresholds implements SettingsStore.
func (s *PgStore) SetAnomalyThresholds(ctx context.Context, orgID string, warning, critical float64) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO anomaly_settings (org_id, warning_threshold, critical_threshold)
		VALUES ($1, $2, $3)
		ON CONFLICT (org_id) DO UPDATE
		SET warning_threshold = EXCLUDED.warning_threshold,
		    critical_threshold = EXCLUDED.critical_threshold,
		    updated_at = NOW()
	`, orgID, warning, critical)
	if err != nil {
		return fmt.Errorf("setting anomaly thresholds: %w", err)
	}
	return nil
}

// ListOrgIDsWithCost implements SettingsStore.
func (s *PgStore) ListOrgIDsWithCost(ctx context.Context, since time.Time) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT org_ref_of(p.org_id)
		FROM usage_daily ud
		JOIN projects p ON p.id = ud.project_id
		WHERE ud.day >= $1
		  AND ud.meter IN ('compute_cost', 'token_cost', 'reported_cost')
		  AND p.org_id IS NOT NULL
		ORDER BY 1
	`, since)
	if err != nil {
		return nil, fmt.Errorf("listing orgs with cost: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scanning org id: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ListProjectsByOrg returns the ids of an org's live projects.
func (s *PgStore) ListProjectsByOrg(ctx context.Context, orgID string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id
		FROM projects
		WHERE org_id = $1
		  AND deleted_at IS NULL
	`, orgID)
	if err != nil {
		return nil, fmt.Errorf("listing projects by org: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scanning project id: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
