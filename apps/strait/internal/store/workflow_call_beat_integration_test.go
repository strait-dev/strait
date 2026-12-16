//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// beatAt reads the heartbeat of the open attempt of a run of j.
func (j *journalDB) beatAt(t *testing.T, runID string) time.Time {
	t.Helper()
	var beat time.Time
	require.NoError(t, j.Pool.QueryRow(t.Context(),
		`SELECT heartbeat_at FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, runID).Scan(&beat))
	return beat
}

// ageBeat makes the heartbeat of the open attempt of a run of j that old.
func (j *journalDB) ageBeat(t *testing.T, runID string, age time.Duration) time.Time {
	t.Helper()
	_, err := j.Pool.Exec(t.Context(), `
		UPDATE run_attempts SET heartbeat_at = now() - make_interval(secs => $2::float8), lease_duration = interval '1 minute'
		WHERE run_id = $1 AND outcome IS NULL`, runID, age.Seconds())
	require.NoError(t, err)
	return j.beatAt(t, runID)
}

// A beat of a workflow call whose lease was renewed less than a third of it ago writes nothing and still counts
// as found, so the holder is not told it lost the run; a beat of an older lease renews it, alone and in a batch.
// Each beat is the Flush of specs/runs (RunsWorkflow.cfg): the lease stays fresh, which is all the model holds of
// it. A beat from a claim the run left is refused whether or not the lease was renewed (RUNS-092).
func TestWorkflowCallBeat_SkipsALeaseRenewedInItsLastThird_RUNS092(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	ctx := t.Context()
	runs := wftrace.New(wftrace.Vars{}, wftrace.Set("st", "queued"), wftrace.Set("att", 1), wftrace.Set("owner", 0),
		wftrace.Set("hb", "old"))
	renewed, claim := j.running(t, j.project, j.workflow, j.version, nil)
	require.NoError(t, runs.Record("Claim", nil, wftrace.Set("st", "running"), wftrace.Set("owner", 1),
		wftrace.Set("hb", "fresh")))
	due, dueClaim := j.running(t, j.project, j.workflow, j.version, nil)

	before := j.ageBeat(t, renewed, 5*time.Second)
	require.NoError(t, j.q.UpdateHeartbeat(store.WithRunClaim(ctx, renewed, claim), renewed))
	assert.True(t, j.beatAt(t, renewed).Equal(before), "a lease renewed 5 s ago of 60 s is not written again")
	require.NoError(t, runs.Record("Flush", []any{1}))

	require.ErrorIs(t, j.q.UpdateHeartbeat(store.WithRunClaim(ctx, renewed, claim+1), renewed), store.ErrRunConflict,
		"a claim the run left is refused, renewed lease or not")
	assert.True(t, j.beatAt(t, renewed).Equal(before))

	before = j.ageBeat(t, renewed, 25*time.Second)
	require.NoError(t, j.q.UpdateHeartbeat(store.WithRunClaim(ctx, renewed, claim), renewed))
	assert.True(t, j.beatAt(t, renewed).After(before), "a lease older than a third is renewed")
	require.NoError(t, runs.Record("Flush", []any{1}))

	renewedBefore := j.ageBeat(t, renewed, 5*time.Second)
	dueBefore := j.ageBeat(t, due, 25*time.Second)
	batch := store.WithRunClaims(ctx, map[string]int64{renewed: claim, due: dueClaim})
	require.NoError(t, j.q.BatchUpdateHeartbeat(batch, []string{renewed, due}))
	assert.True(t, j.beatAt(t, renewed).Equal(renewedBefore), "the batch leaves the renewed lease alone")
	assert.True(t, j.beatAt(t, due).After(dueBefore), "the batch renews the other")
	require.NoError(t, runs.Record("Flush", []any{1}))

	tracelog.Conform(t, runs.Log(), tracelog.Model{
		Spec: "../../specs/runs/Runs.tla", Config: "../../specs/runs/RunsWorkflow.cfg",
	})
}

// A job attempt has no journal save to renew its lease, so its beat always writes, however recent its last one
// (RUNS-092).
func TestJobBeat_AlwaysWrites_RUNS092(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	run, _ := batchRun(t, ctx, q, testutil.ID("project-job-beat-renewed"))
	_, err := testDB.Pool.Exec(ctx, `
		UPDATE run_attempts SET heartbeat_at = now() - interval '1 second', lease_duration = interval '1 minute'
		WHERE run_id = $1 AND outcome IS NULL`, run.ID)
	require.NoError(t, err)
	before := heartbeatOf(t, ctx, run.ID)

	require.NoError(t, q.UpdateHeartbeat(ctx, run.ID))

	after := heartbeatOf(t, ctx, run.ID)
	require.NotNil(t, before)
	require.NotNil(t, after)
	assert.True(t, after.After(*before))
}
