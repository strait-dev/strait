//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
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
	assert.NotContains(t, source, "job_runs")

	for _, required := range []string{
		"run_events (id, run_id, type, level, message, data, created_at)",
		"'loadtest_flood'",
		"runs (id, definition_id, project_id, state, payload, triggered_by, created_at)",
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
		"USING runs jr",
		"re.run_id = jr.id",
		"jr.project_id = $1",
		"AND re.run_id = $2",
		"DELETE FROM runs",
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

//nolint:paralleltest // it swaps the package docker container lister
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

//nolint:paralleltest // it swaps the package docker container lister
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

//nolint:paralleltest // it swaps the package docker container lister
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

func TestDUR106_DiskFullFillsOnlyABoundedLoopImage(t *testing.T) {
	t.Parallel()

	loop := "overlay / overlay rw 0 0\n/dev/vda1 /var/lib/postgresql ext4 rw 0 0\n/dev/loop3 /var/lib/postgresql ext4 rw 0 0\n"
	require.NoError(t, requireChaosDisk(loop, 16<<30))

	err := requireChaosDisk("/dev/vda1 /var/lib/postgresql ext4 rw 0 0\n", 16<<30)
	require.ErrorContains(t, err, "not on its own loop image")
	require.ErrorContains(t, requireChaosDisk("overlay / overlay rw 0 0\n", 16<<30), "not on its own loop image")
	require.ErrorContains(t, requireChaosDisk(loop, 500<<30), "is not a chaos disk")

	size, free, err := parseDiskFree("Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/loop3 16000 1000 15000 7% /var/lib/postgresql\n")
	require.NoError(t, err)
	assert.Equal(t, int64(16000*1024), size)
	assert.Equal(t, int64(15000*1024), free)
	_, _, err = parseDiskFree("df: not found")
	require.Error(t, err)
}

//nolint:paralleltest // it swaps the package docker container lister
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

// A throttled job create must not leave the scenarios without their jobs.
func TestDUR105_CreateJobWaitsOutAThrottledAPI(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) < 3 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job-1"}`))
	}))
	t.Cleanup(srv.Close)
	h := &Harness{Config: HarnessConfig{StraitURL: srv.URL}, httpClient: srv.Client()}

	id, err := h.CreateJob(t.Context(), "project", JobConfig{Slug: "throttled"})
	require.NoError(t, err)
	assert.Equal(t, "job-1", id)
	assert.Equal(t, int64(3), calls.Load())
}

// A server that is still coming back cannot be read yet, which says nothing
// about corruption; a report from one that can be read is final.
func TestDUR102_CorruptionCheckWaitsForTheServer(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		outputs []string
		calls   int
		failed  bool
	}{
		"a server in recovery is asked again": {
			outputs: []string{
				`pg_amcheck: error: connection to server on socket "/run/postgresql/.s.PGSQL.5432" failed: FATAL:  the database system is in recovery mode`,
				`pg_amcheck: error: query failed: server closed the connection unexpectedly`,
				"",
			},
			calls: 3,
		},
		"a corruption report is not retried": {
			outputs: []string{`heap table "strait.public.job_runs", block 3, offset 1: tuple data is invalid`, ""},
			calls:   1,
			failed:  true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			calls := 0
			out, err := checkWhenServerUp(t.Context(), time.Millisecond, func(context.Context) (string, error) {
				out := tc.outputs[calls]
				calls++
				if out == "" {
					return out, nil
				}
				return out, errors.New("exit status 1")
			})

			assert.Equal(t, tc.calls, calls)
			if tc.failed {
				require.Error(t, err)
				assert.Equal(t, tc.outputs[0], out)
				return
			}
			require.NoError(t, err)
		})
	}
}
