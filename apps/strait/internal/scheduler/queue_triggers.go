package scheduler

import (
	"context"
	"fmt"

	"strait/internal/store"
)

// EnsureQueueTriggersPresent fails loudly at startup if any of the
// critical queue triggers are missing. This prevents silent fallback
// from pg_notify-driven workers to poll-only mode when an operator
// inadvertently drops a trigger.
func EnsureQueueTriggersPresent(ctx context.Context, db store.DBTX) error {
	required := []struct {
		name     string
		relation string
		function string
	}{
		{name: "trg_runs_queue_wake_insert_notify", relation: "runs", function: "notify_queue_wake_insert_stmt"},
		{name: "trg_runs_queue_wake_update_notify", relation: "runs", function: "notify_queue_wake_update_stmt"},
	}
	for _, trigger := range required {
		var present bool
		err := db.QueryRow(ctx,
			`SELECT EXISTS(
				SELECT 1
				FROM pg_trigger t
				JOIN pg_proc p ON p.oid = t.tgfoid
				WHERE t.tgname = $1
				  AND t.tgrelid = $2::regclass
				  AND p.proname = $3
				  AND NOT t.tgisinternal
				  AND t.tgenabled IN ('O', 'A')
			)`,
			trigger.name,
			trigger.relation,
			trigger.function,
		).Scan(&present)
		if err != nil {
			return fmt.Errorf("trigger presence check for %s: %w", trigger.name, err)
		}
		if !present {
			return fmt.Errorf("required queue trigger %q is missing, disabled, or misconfigured -- queue will silently degrade to poll-only; re-run migrations or investigate manual DDL", trigger.name)
		}
	}
	return nil
}
