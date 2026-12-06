//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDUR106_ChaosHarnessDoesNotUseHostWideProcessKills(t *testing.T) {
	t.Parallel()

	data, err := os.ReadFile("chaos.go")
	require.NoError(t, err)

	source := string(data)
	for _, forbidden := range []string{`"pkill"`, `"killall"`, `"pgrep"`} {
		assert.NotContains(t, source, forbidden)
	}
}

func TestDUR075_RunEventFloodUsesCurrentSchema(t *testing.T) {
	t.Parallel()

	data, err := os.ReadFile("chaos.go")
	require.NoError(t, err)

	source := string(data)
	assert.NotContains(t, source, "event_type")
	assert.NotContains(t, source, "run_events (id, run_id, project_id")
	assert.NotContains(t, source, "job_runs (id, job_id, project_id, status, payload, triggered_by, created_at, updated_at)")

	for _, required := range []string{
		"run_events (id, run_id, type, level, message, data, created_at)",
		"'loadtest_flood'",
		"job_runs (id, job_id, project_id, status, payload, triggered_by, created_at)",
		"'scenario', 'clock_skew'",
	} {
		assert.Contains(t, source, required)
	}
}

func TestDUR106_RunEventFloodCleanupIsRunScoped(t *testing.T) {
	t.Parallel()

	data, err := os.ReadFile("chaos.go")
	require.NoError(t, err)

	source := string(data)
	for _, required := range []string{
		"DELETE FROM run_events re",
		"USING job_runs jr",
		"re.run_id = jr.id",
		"jr.project_id = $1",
		"AND re.run_id = $2",
		"DELETE FROM job_runs",
		"WHERE id = $2",
	} {
		assert.Contains(t, source, required)
	}
}

func TestDUR106_ChaosHarnessCleanupUsesDetachedContext(t *testing.T) {
	t.Parallel()

	data, err := os.ReadFile("chaos.go")
	require.NoError(t, err)

	source := string(data)
	assert.Contains(t, source, "func chaosCleanupContext() (context.Context, context.CancelFunc)")
	assert.Contains(t, source, "func runEventFloodCleanupContext() (context.Context, context.CancelFunc)")

	for _, required := range []string{
		"exec.CommandContext(cleanupCtx, \"docker\", \"start\", container)",
		"func (ce *ChaosEngine) killAndRestart(ctx context.Context, container string, hold time.Duration) error",
		"ce.harness.Pool.Exec(cleanupCtx, `",
		"exec.CommandContext(cleanupCtx, \"docker\", \"start\", redisContainer)",
		"exec.CommandContext(cleanupCtx, \"docker\", \"start\", straitContainer)",
		"_ = c.Close(cleanupCtx)",
		"_ = holder.Close(cleanupCtx)",
		"_ = exhauster.Close(cleanupCtx)",
	} {
		assert.Contains(t, source, required)
	}
}

func TestDUR106_ChaosHarnessDatabaseFaultsStayInTheTestDatabase(t *testing.T) {
	t.Parallel()

	data, err := os.ReadFile("chaos.go")
	require.NoError(t, err)

	source := string(data)
	// Terminating backends is limited to the test database and never the
	// harness's own pressure connections.
	assert.Contains(t, source, "WHERE datname = current_database() AND pid <> ALL($1::bigint[]) AND state = 'idle'")
	// The exhaustion locks use the two-key form, which cannot collide with
	// Strait's one-key leader locks.
	assert.Contains(t, source, "pg_try_advisory_lock($1, k)")
}

func TestDUR106_FindContainerRequiresExactLoadtestContainerName(t *testing.T) {
	restore := stubDockerContainerNames(t, []string{
		"customer-postgres",
		"strait-postgres-backup",
		"strait-postgres",
		"other-redis",
	})
	defer restore()

	got, err := findContainer("postgres")
	require.NoError(t, err)
	assert.Equal(t, "strait-postgres", got)
}

func TestDUR106_FindContainerFailsClosedWhenOnlySubstringMatches(t *testing.T) {
	restore := stubDockerContainerNames(t, []string{
		"customer-postgres",
		"strait-postgres-backup",
		"project-redis",
	})
	defer restore()

	got, err := findContainer("postgres")
	require.Error(t, err)
	assert.Empty(t, got)
}

func TestDUR106_FindContainerUsesExplicitLoadtestOverrideExactly(t *testing.T) {
	t.Setenv("LOADTEST_REDIS_CONTAINER", "strait-pr-147-redis")

	restore := stubDockerContainerNames(t, []string{
		"strait-redis",
		"strait-pr-147-redis-extra",
		"strait-pr-147-redis",
	})
	defer restore()

	got, err := findContainer("redis")
	require.NoError(t, err)
	assert.Equal(t, "strait-pr-147-redis", got)
}

func TestDUR106_FindContainerPropagatesDockerListError(t *testing.T) {
	want := errors.New("docker unavailable")

	orig := listDockerContainerNames
	listDockerContainerNames = func() ([]string, error) {
		return nil, want
	}
	t.Cleanup(func() {
		listDockerContainerNames = orig
	})

	_, err := findContainer("postgres")
	require.ErrorIs(t, err, want)
}

func TestDUR104_CascadingFailureFailsClosedWhenRedisMissing(t *testing.T) {
	restore := stubDockerContainerNames(t, []string{"strait"})
	defer restore()

	ce := &ChaosEngine{}
	err := ce.chaosCascadingFailure(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "finding redis container")
}

func TestTrafficSpikeFailsClosedWhenAllTriggersFail(t *testing.T) {
	t.Parallel()

	ce := &ChaosEngine{
		loadRate: 10,
		ledger:   newChaosLedger(),
		trigger: func(context.Context, string, string, map[string]any) (string, error) {
			return "", &TriggerStatusError{StatusCode: 503}
		},
	}

	attempts, successes, err := ce.runTrafficSpike(t.Context(), 20*time.Millisecond, time.Millisecond)
	require.Error(t, err)
	assert.NotZero(t, attempts)
	assert.Zero(t, successes)
	assert.NotZero(t, ce.errorCount.Load())

	accepted, rejected := ce.ledger.snapshot()
	assert.Empty(t, accepted)
	assert.NotZero(t, rejected["http_503"])
}

func TestTrafficSpikeRequiresAtLeastOneAttempt(t *testing.T) {
	t.Parallel()

	ce := &ChaosEngine{loadRate: 1}
	attempts, successes, err := ce.runTrafficSpike(t.Context(), time.Nanosecond, time.Hour)
	require.Error(t, err)
	assert.Zero(t, attempts)
	assert.Zero(t, successes)
}

func TestTrafficSpikeCountsSuccessfulTriggers(t *testing.T) {
	t.Parallel()

	ce := &ChaosEngine{
		loadRate: 10,
		ledger:   newChaosLedger(),
		trigger: func(context.Context, string, string, map[string]any) (string, error) {
			return "run-1", nil
		},
	}

	attempts, successes, err := ce.runTrafficSpike(t.Context(), 20*time.Millisecond, time.Millisecond)
	require.NoError(t, err)
	assert.NotZero(t, attempts)
	assert.NotZero(t, successes)
	assert.Equal(t, successes, ce.triggerCount.Load())
	assert.Equal(t, successes, ce.ledger.acceptedCount())
}

func stubDockerContainerNames(t *testing.T, names []string) func() {
	t.Helper()

	orig := listDockerContainerNames
	listDockerContainerNames = func() ([]string, error) {
		return append([]string(nil), names...), nil
	}
	return func() {
		listDockerContainerNames = orig
	}
}
