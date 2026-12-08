package store

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/jackc/pgx/v5/pgconn"
)

// ErrAdmissionLockBusy means other triggers held the rows of an admission for
// too long.
var ErrAdmissionLockBusy = errors.New("trigger admission contended")

const (
	admissionLockTimeout      = "2500ms"
	admissionStatementTimeout = "250ms"

	// One statement sets both, because each statement is a round trip made while
	// the transaction holds its connection.
	setAdmissionTimeoutsSQL = "SELECT set_config('statement_timeout', '" + admissionStatementTimeout +
		"', true), set_config('lock_timeout', '" + admissionLockTimeout + "', true)"

	// A null value resets a setting to the connection's own.
	resetAdmissionTimeoutsSQL = `SELECT set_config('statement_timeout', NULL, true), set_config('lock_timeout', NULL, true)`
)

// SetAdmissionTimeouts bounds each statement of an admission transaction and the
// wait for the locks LockAdmission takes. Both last until the transaction ends or
// ResetAdmissionTimeouts runs.
func SetAdmissionTimeouts(ctx context.Context, tx DBTX) error {
	if _, err := tx.Exec(ctx, setAdmissionTimeoutsSQL); err != nil {
		return fmt.Errorf("set trigger admission timeouts: %w", err)
	}
	return nil
}

// ResetAdmissionTimeouts puts the timeouts of an admission back to the
// connection's own values. SET LOCAL outlives the release of a savepoint, so an
// admission inside a larger transaction calls this before it releases.
func ResetAdmissionTimeouts(ctx context.Context, tx DBTX) error {
	if _, err := tx.Exec(ctx, resetAdmissionTimeoutsSQL); err != nil {
		return fmt.Errorf("reset trigger admission timeouts: %w", err)
	}
	return nil
}

// ProjectAdmissionLockID is the advisory lock key of a project's admission. Every
// source of runs that counts a limit of the project (an API trigger, a schedule
// fire, a debounce) holds it while it counts and inserts, so two of them cannot
// both take the last free place.
func ProjectAdmissionLockID(projectID string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("trigger-limit:"))
	_, _ = h.Write([]byte(projectID))
	return int64(h.Sum64() >> 1)
}

// AdmissionLocks names what an admission locks. An empty field locks nothing.
type AdmissionLocks struct {
	// ProjectID is the project whose admission lock is taken.
	ProjectID string
	// SettingsProjectID is the project whose settings row is locked.
	SettingsProjectID string
	// JobID is the job whose row is locked.
	JobID string
}

// LockAdmission takes the locks of an admission until tx ends, so that two
// triggers under one limit cannot both count the last free place. The order is
// the same for every caller: the project's admission lock, then its settings
// row, then the job's row. A schedule fire takes the first alone, which is why
// the API takes it too. The wait for a lock is bounded by the lock timeout
// SetAdmissionTimeouts sets, which the caller sets first.
func LockAdmission(ctx context.Context, tx DBTX, locks AdmissionLocks) error {
	if locks == (AdmissionLocks{}) {
		return nil
	}
	if locks.ProjectID != "" {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", ProjectAdmissionLockID(locks.ProjectID)); err != nil {
			return classifyAdmissionLockError(err)
		}
	}
	if locks.SettingsProjectID != "" {
		var locked string
		if err := tx.QueryRow(ctx, `
			SELECT project_id
			FROM project_settings
			WHERE project_id = $1
			FOR UPDATE`, locks.SettingsProjectID).Scan(&locked); err != nil {
			return classifyAdmissionLockError(err)
		}
	}
	if locks.JobID != "" {
		var locked string
		if err := tx.QueryRow(ctx, `
			SELECT id
			FROM jobs
			WHERE id = $1
			FOR UPDATE`, locks.JobID).Scan(&locked); err != nil {
			return classifyAdmissionLockError(err)
		}
	}
	return nil
}

func classifyAdmissionLockError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "40P01" || pgErr.Code == "55P03") {
		return ErrAdmissionLockBusy
	}
	return fmt.Errorf("acquire trigger admission lock: %w", err)
}
