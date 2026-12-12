package health

import (
	"context"
	"errors"
	"fmt"
)

// AuditDMLPrivilegeChecker reports whether the current database role is unable
// to change Record entries. *store.Queries implements it with privilege checks
// on record_entries.
type AuditDMLPrivilegeChecker interface {
	// AuditEventsDMLRestricted returns true when the role cannot update, delete
	// or truncate record_entries. A nil error with false is a valid answer, not
	// a probe failure.
	AuditEventsDMLRestricted(ctx context.Context) (bool, error)
}

// NewAuditDMLGuardProbe returns a non-critical Checker that reports degraded
// when the database role can change Record entries. The hash chain still
// detects a change; the role restriction stops the application from making one,
// so its absence is worth an alert but not an outage.
func NewAuditDMLGuardProbe(checker AuditDMLPrivilegeChecker) Checker {
	return NewCriticalChecker("audit_dml_guard", false, func(ctx context.Context) error {
		if checker == nil {
			return nil
		}
		restricted, err := checker.AuditEventsDMLRestricted(ctx)
		if err != nil {
			return fmt.Errorf("audit DML privilege probe failed: %w", err)
		}
		if !restricted {
			return errors.New("the database role can update, delete or truncate record_entries; " +
				"connect as the strait_app role, or grant another role with record_restrict_role")
		}
		return nil
	})
}
