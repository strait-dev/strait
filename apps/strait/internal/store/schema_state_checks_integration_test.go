//go:build integration

package store_test

import (
	"context"
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/testutil"
)

// schemaStateColumns is every state column with a CHECK, with the domain values
// the CHECK must list. Adding a value on one side only fails the test.
var schemaStateColumns = map[string][]string{
	"approval_routes.timeout_outcome": stateNames([]approvals.TimeoutOutcome{approvals.TimeoutReject, approvals.TimeoutEscalate}),
	"approvals.state": stateNames([]string{
		approvals.StatePending, approvals.StateApproved, approvals.StateRejected, approvals.StateExpired, approvals.StateCanceled,
	}),
	"approvals.timeout_outcome": stateNames([]approvals.TimeoutOutcome{approvals.TimeoutReject, approvals.TimeoutApprove}),
	// Only the statements of internal/store/bigvalue.go and internal/bigvalue name these.
	"big_values.state":             {"deleting", "stored", "uploading", "used"},
	"canary_deployments.status":    stateNames(domain.CanaryStatuses()),
	"cli_device_codes.status":      stateNames(domain.DeviceCodeStatuses()),
	"connections.state":            stateNames(domain.ConnectionStates()),
	"deployment_versions.status":   stateNames(domain.DeploymentVersionStatuses()),
	"endpoint_circuit_state.state": stateNames(domain.CircuitStates()),
	"idempotency_keys.status":      stateNames(domain.IdempotencyKeyStatuses()),
	"outbox_claims.status":         stateNames(domain.OutboxClaimStatuses()),
	"run_attempts.outcome":         stateNames(domain.AttemptOutcomes()),
	"run_stats.outcome":            stateNames(domain.RunStatsOutcomes()),
	"run_waits.status":             stateNames(domain.EventTriggerStatuses()),
	"webhook_deliveries.status":    stateNames(domain.WebhookStatuses()),
	"worker_tasks.status":          stateNames(domain.WorkerTaskStatuses()),
	"workers.status":               stateNames(domain.WorkerStatuses()),
	"workflow_run_steps.state":     stateNames(domain.StepStates()),
	// Only the statements of internal/store/workflow_wait*.go name these (specs/workflowwait).
	"workflow_run_waits.state": {"canceled", "expired", "open", "resolved"},
}

// schemaUncheckedStateColumns are the state columns of tables a later phase
// rebuilds, which keep today's shape until then.
var schemaUncheckedStateColumns = map[string]string{
	"compensation_runs.status":       "P5",
	"run_waits.notify_status":        "P5",
	"notification_deliveries.status": "P6",
	"worker_tasks.result_status":     "P4",
	"pipeline_step_runs.status":      "P5",
}

// schemaRuleFunctionStateColumns are the state columns whose values a function in a CHECK holds.
// TestRunRules_MatchTheDomain tries the values of the runs columns.
var schemaRuleFunctionStateColumns = []string{"runs.failure_reason", "runs.state", "runs.undo_state"}

func stateNames[S ~string](values []S) []string {
	names := make([]string, 0, len(values))
	for _, value := range values {
		names = append(names, string(value))
	}
	slices.Sort(names)
	return names
}

var checkLiteral = regexp.MustCompile(`'([a-z_]+)'::text`)

func TestSchemaStateChecks(t *testing.T) {
	ctx := context.Background()

	// A state column holds text and is named for a state. Its value CHECK is the
	// one that compares it with an array of literals. A generated column takes its
	// value from a column that is checked itself.
	rows, err := testDB.Pool.Query(ctx, `
		SELECT c.relname || '.' || a.attname,
		       COALESCE((SELECT pg_get_constraintdef(k.oid) FROM pg_constraint k
		                 WHERE k.conrelid = c.oid AND k.contype = 'c' AND k.conkey = ARRAY[a.attnum]
		                   AND pg_get_constraintdef(k.oid) LIKE '%= ANY (ARRAY[%'), '')
		FROM pg_class c
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
		WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p') AND NOT c.relispartition
		  AND a.atttypid = 'text'::regtype
		  AND a.attname ~ '(^|_)(state|status|outcome)$|^failure_reason$'`)
	require.NoError(t, err)
	defer rows.Close()

	checked := map[string][]string{}
	var unchecked []string
	for rows.Next() {
		var column, definition string
		require.NoError(t, rows.Scan(&column, &definition))
		if definition == "" {
			unchecked = append(unchecked, column)
			continue
		}
		var values []string
		for _, match := range checkLiteral.FindAllStringSubmatch(definition, -1) {
			values = append(values, match[1])
		}
		slices.Sort(values)
		checked[column] = values
	}
	require.NoError(t, rows.Err())

	t.Run("DB-053 every state CHECK lists the domain values", func(t *testing.T) {
		testutil.AssertEqual(t, checked, schemaStateColumns)
	})

	t.Run("DB-053 a state column without a list in a CHECK has a rule function or belongs to a later phase", func(t *testing.T) {
		slices.Sort(unchecked)
		want := slices.Clone(schemaRuleFunctionStateColumns)
		for column := range schemaUncheckedStateColumns {
			want = append(want, column)
		}
		slices.Sort(want)
		assert.Equal(t, want, unchecked)
	})
}
