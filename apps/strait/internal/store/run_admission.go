package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
)

// ErrAdmissionLockBusy means other triggers held the rows of an admission for
// too long.
var ErrAdmissionLockBusy = errors.New("trigger admission contended")

const (
	admissionLockTimeout      = "2500ms"
	admissionStatementTimeout = "250ms"

	setAdmissionLockTimeoutSQL      = "SET LOCAL lock_timeout = '" + admissionLockTimeout + "'"
	setAdmissionStatementTimeoutSQL = "SET LOCAL statement_timeout = '" + admissionStatementTimeout + "'"

	// A null value resets a setting to the connection's own.
	resetAdmissionTimeoutsSQL = `SELECT set_config('statement_timeout', NULL, true), set_config('lock_timeout', NULL, true)`
)

// SetAdmissionStatementTimeout bounds each statement of an admission
// transaction.
func SetAdmissionStatementTimeout(ctx context.Context, tx DBTX) error {
	if _, err := tx.Exec(ctx, setAdmissionStatementTimeoutSQL); err != nil {
		return fmt.Errorf("set trigger admission statement timeout: %w", err)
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

// LockAdmissionRows locks the project's settings row and the job's row until tx
// ends, so that two triggers under one limit cannot both count the last free
// place. An empty id locks nothing.
func LockAdmissionRows(ctx context.Context, tx DBTX, projectID, jobID string) error {
	if projectID == "" && jobID == "" {
		return nil
	}
	if _, err := tx.Exec(ctx, setAdmissionLockTimeoutSQL); err != nil {
		return fmt.Errorf("set trigger admission lock timeout: %w", err)
	}
	if projectID != "" {
		var locked string
		if err := tx.QueryRow(ctx, `
			SELECT project_id
			FROM project_settings
			WHERE project_id = $1
			FOR UPDATE`, projectID).Scan(&locked); err != nil {
			return classifyAdmissionLockError(err)
		}
	}
	if jobID != "" {
		var locked string
		if err := tx.QueryRow(ctx, `
			SELECT id
			FROM jobs
			WHERE id = $1
			FOR UPDATE`, jobID).Scan(&locked); err != nil {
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
