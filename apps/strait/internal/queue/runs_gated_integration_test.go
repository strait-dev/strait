//go:build integration

package queue_test

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A gated run is a queued run its endpoint's gate refused. It waits with no
// ready event until the gate opens, or until it is released as the probe.

const gateReason = "endpoint circuit breaker open"

// gatedRunSet is a job with runs refused by the gate of one endpoint.
type gatedRunSet struct {
	*limitedRunSet
	gate string
}

func newGatedRunSet(t *testing.T, scenario string) *gatedRunSet {
	t.Helper()
	set := newLimitedRunSet(t, testutil.ID(scenario))
	return &gatedRunSet{limitedRunSet: set, gate: dispatch.EndpointKey(set.job.ProjectID, set.job.EnvironmentID, "https://example.com/"+scenario)}
}

// refuse claims one run and parks it behind the gate, as the executor does when
// the guards refuse the call.
func (s *gatedRunSet) refuse(t *testing.T, runs ...domain.JobRun) {
	t.Helper()
	for i := range runs {
		require.NoError(t, s.q.ParkBehindGate(s.ctx, &runs[i], s.gate, gateReason))
	}
}

// enqueueRefused enqueues n runs, claims them and refuses them all.
func (s *gatedRunSet) enqueueRefused(t *testing.T, n int) []string {
	t.Helper()
	ids := make([]string, 0, n)
	for range n {
		ids = append(ids, s.enqueue(t, ""))
	}
	claimed := s.claimAll(t)
	require.ElementsMatch(t, ids, claimedIDs(claimed))
	s.refuse(t, claimed...)
	return ids
}

// gated returns the runs still behind the gate, and those released as probes.
func (s *gatedRunSet) gated(t *testing.T) (waiting, probes []string) {
	t.Helper()
	rows, err := testDB.Pool.Query(s.ctx, `
		SELECT run_id::text, released_at IS NOT NULL FROM run_parked
		WHERE gate = $1 ORDER BY run_created_at, run_id`, s.gate)
	require.NoError(t, err)
	var id string
	var released bool
	_, err = pgx.ForEachRow(rows, []any{&id, &released}, func() error {
		if released {
			probes = append(probes, id)
			return nil
		}
		waiting = append(waiting, id)
		return nil
	})
	require.NoError(t, err)
	return waiting, probes
}

func (s *gatedRunSet) sweep(t *testing.T) int64 {
	t.Helper()
	released, err := s.q.ReleaseGatedRuns(s.ctx)
	require.NoError(t, err)
	return released
}

func (s *gatedRunSet) openCircuit(t *testing.T) {
	t.Helper()
	require.NoError(t, s.st.RecordEndpointCircuitFailure(s.ctx, s.gate, time.Now(), 1, time.Hour))
}

func (s *gatedRunSet) endCooldown(t *testing.T) {
	t.Helper()
	_, err := testDB.Pool.Exec(s.ctx,
		`UPDATE endpoint_circuit_state SET half_open_until = now() - interval '1 second' WHERE endpoint_url = $1`, s.gate)
	require.NoError(t, err)
}

func (s *gatedRunSet) circuitSuccess(t *testing.T) {
	t.Helper()
	require.NoError(t, s.st.RecordEndpointCircuitSuccess(s.ctx, s.gate))
}

// setHealth writes the endpoint's score, last touched age ago.
func (s *gatedRunSet) setHealth(t *testing.T, score float64, age time.Duration) {
	t.Helper()
	require.NoError(t, s.st.UpsertEndpointHealthScore(s.ctx, &domain.EndpointHealthScore{EndpointURL: s.gate, HealthScore: score}))
	_, err := testDB.Pool.Exec(s.ctx,
		`UPDATE endpoint_health_scores SET health_score = $2, updated_at = now() - $3::interval WHERE endpoint_url = $1`,
		s.gate, score, age)
	require.NoError(t, err)
}

func (s *gatedRunSet) run(t *testing.T, id string) *domain.JobRun {
	t.Helper()
	run, err := s.st.GetRun(s.ctx, id)
	require.NoError(t, err)
	return run
}

func TestRunsGatedByAClosedEndpoint(t *testing.T) {
	t.Run("DISP-120 a refused run is queued again on the same attempt, with no ready event", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-120")
		set.openCircuit(t)
		ids := set.enqueueRefused(t, 2)

		for _, id := range ids {
			run := set.run(t, id)
			assert.Equal(t, domain.RunStateQueued, run.Status)
			assert.Equal(t, 1, run.Attempt)
			assert.Equal(t, gateReason, run.Error)
			assert.Empty(t, run.Metadata["snooze_count"], "a refusal spends no snooze budget")
		}
		waiting, probes := set.gated(t)
		assert.ElementsMatch(t, ids, waiting)
		assert.Empty(t, probes)
		assert.Zero(t, set.active(t), "a gated run holds no slot")
		assert.Zero(t, returnedEvents(t, set.ctx))
		assert.Zero(t, set.reconcileAged(t), "the reconciler leaves gated runs alone")
		assert.Empty(t, set.claimAll(t))
	})

	t.Run("DISP-120 nothing is released while the circuit cools down", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-120-cooling")
		set.openCircuit(t)
		ids := set.enqueueRefused(t, 2)

		assert.Zero(t, set.sweep(t))
		waiting, _ := set.gated(t)
		assert.ElementsMatch(t, ids, waiting)
	})

	t.Run("DISP-120 a run another holder moved is not parked", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-120-moved")
		id := set.enqueue(t, "")
		claimed := set.claimAll(t)
		require.Len(t, claimed, 1)
		set.finish(t, id)

		err := set.q.ParkBehindGate(set.ctx, &claimed[0], set.gate, gateReason)

		require.ErrorIs(t, err, store.ErrRunConflict)
		waiting, probes := set.gated(t)
		assert.Empty(t, waiting)
		assert.Empty(t, probes)
	})

	t.Run("DISP-121 the cooldown releases one probe, and no second while it is unclaimed", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-121")
		set.openCircuit(t)
		ids := set.enqueueRefused(t, 3)
		set.endCooldown(t)

		assert.Equal(t, int64(1), set.sweep(t))
		assert.Zero(t, set.sweep(t))
		waiting, probes := set.gated(t)
		assert.Equal(t, ids[:1], probes)
		assert.Equal(t, ids[1:], waiting)
		assert.Equal(t, ids[:1], claimedIDs(set.claimAll(t)))
	})

	t.Run("DISP-121 a success releases every run behind the gate", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-121-success")
		set.openCircuit(t)
		ids := set.enqueueRefused(t, 3)
		set.circuitSuccess(t)

		assert.Equal(t, int64(3), set.sweep(t))
		assert.ElementsMatch(t, ids, claimedIDs(set.claimAll(t)))
		waiting, probes := set.gated(t)
		assert.Empty(t, waiting)
		assert.Empty(t, probes)
	})

	t.Run("DISP-121 a failed probe does not release the backlog", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-121-failed")
		set.openCircuit(t)
		set.enqueueRefused(t, 3)
		require.NoError(t, set.st.RecordEndpointCircuitSuccess(set.ctx, set.gate))
		require.NoError(t, set.st.RecordEndpointCircuitFailure(set.ctx, set.gate, time.Now(), 5, time.Hour))

		assert.Equal(t, int64(1), set.sweep(t), "one failure since the last success is worth a probe only")
		waiting, probes := set.gated(t)
		assert.Len(t, waiting, 2)
		assert.Len(t, probes, 1)
	})

	t.Run("DISP-121 the probe goes to the run with the fewest attempts", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-121-attempts")
		set.openCircuit(t)
		retried := set.backoffRun(t)
		claimed := set.reclaim(t, 1)
		require.Equal(t, []string{retried}, claimedIDs(claimed))
		set.refuse(t, claimed...)
		fresh := set.enqueueRefused(t, 1)
		set.endCooldown(t)

		assert.Equal(t, int64(1), set.sweep(t))
		_, probes := set.gated(t)
		assert.Equal(t, fresh, probes)
	})

	t.Run("DISP-126 an unhealthy endpoint is owed one probe per cooldown", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-126")
		set.enqueueRefused(t, 3)

		set.setHealth(t, domain.EndpointUnhealthyScore-1, 0)
		assert.Zero(t, set.sweep(t), "a probe was just made")

		set.setHealth(t, domain.EndpointUnhealthyScore-1, domain.EndpointProbeCooldown+time.Second)
		assert.Equal(t, int64(1), set.sweep(t))
		_, probes := set.gated(t)
		assert.Len(t, probes, 1)

		set.setHealth(t, domain.EndpointUnhealthyScore, 0)
		assert.Equal(t, int64(2), set.sweep(t), "a successful probe lifts the score and releases the rest")
		assert.Len(t, set.claimAll(t), 3)
	})

	t.Run("DISP-126 a gate no call has touched for several cooldowns is opened", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-126-abandoned")
		set.enqueueRefused(t, 3)
		set.setHealth(t, 0, time.Hour)

		assert.Equal(t, int64(3), set.sweep(t), "the runs no longer call that endpoint")
	})

	t.Run("DISP-121 a slot freed by another run releases no gated run", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-121-slot")
		set.setLimits(t, 2, 0)
		set.openCircuit(t)
		other := set.enqueue(t, "")
		require.Equal(t, []string{other}, claimedIDs(set.claimAll(t)))
		ids := set.enqueueRefused(t, 1)

		set.finish(t, other)

		waiting, probes := set.gated(t)
		assert.Equal(t, ids, waiting)
		assert.Empty(t, probes)
	})

	t.Run("DISP-121 an opened gate releases no more runs than the concurrency limit has room for", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-121-limit")
		set.openCircuit(t)
		ids := set.enqueueRefused(t, 3)
		set.setLimits(t, 1, 0)
		set.circuitSuccess(t)

		assert.Equal(t, int64(3), set.sweep(t))
		assert.Equal(t, ids[:1], claimedIDs(set.claimAll(t)))
		waiting, released := set.parkedRuns(t)
		assert.Equal(t, ids[1:], waiting, "the rest wait for the limit, not the gate")
		assert.Empty(t, released)

		set.finish(t, ids[0])
		assert.Equal(t, ids[1:2], claimedIDs(set.claimAll(t)))
	})

	t.Run("DISP-121 changing the job endpoint releases its gated runs", func(t *testing.T) {
		set := newGatedRunSet(t, "gated-121-moved-endpoint")
		set.openCircuit(t)
		ids := set.enqueueRefused(t, 2)

		_, err := testDB.Pool.Exec(set.ctx, `UPDATE jobs SET endpoint_url = 'https://example.com/moved' WHERE id = $1`, set.job.ID)
		require.NoError(t, err)

		assert.ElementsMatch(t, ids, claimedIDs(set.claimAll(t)))
	})
}
