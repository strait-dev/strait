//go:build integration

package store_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// versionFixture is a workflow with code versions and runs inserted as rows, the way the trigger and a claim leave
// them, so these tests need neither.
type versionFixture struct {
	t        *testing.T
	ctx      context.Context
	project  string
	scope    store.ProjectScope
	workflow string
	versions map[string]string // code version -> id
}

func newVersionFixture(t *testing.T, policy domain.VersionGonePolicy, codeVersions ...string) *versionFixture {
	t.Helper()
	ctx := context.Background()
	f := &versionFixture{t: t, ctx: ctx, project: newID(), versions: map[string]string{}}
	var err error
	f.scope, err = store.NewProjectScope(f.project)
	require.NoError(t, err)
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		INSERT INTO workflows (project_id, slug, version_gone_policy) VALUES ($1, 'orders', $2) RETURNING id::text`,
		f.project, string(policy)).Scan(&f.workflow))
	for _, code := range codeVersions {
		hash := sha256.Sum256([]byte(code))
		var id string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			INSERT INTO workflow_versions (project_id, workflow_id, code_version, definition_hash, name, max_attempts,
				dispatch_mode, queue_name, protocol_version)
			VALUES ($1, $2, $3, $4, 'orders', 3, 'worker', 'default', '1.0') RETURNING id::text`,
			f.project, f.workflow, code, hash[:]).Scan(&id))
		f.versions[code] = id
		_, err := testDB.Pool.Exec(ctx, `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, f.workflow, id)
		require.NoError(t, err)
	}
	return f
}

// run inserts a workflow run on version code in state, with its open attempt claimed as claim 1.
func (f *versionFixture) run(code string, state domain.RunStateName) string {
	f.t.Helper()
	id := newID()
	reason := any(nil)
	if state == domain.RunStateDeadLetter {
		reason = string(domain.FailureReasonCodeChanged)
	}
	_, err := testDB.Pool.Exec(f.ctx, `
		INSERT INTO runs (id, project_id, kind, state, failure_reason, dispatch_mode, definition_id, version_id, payload,
			priority, tags, attempt, max_attempts, ready_generation)
		VALUES ($1, $2, 'workflow', $3, $4, 'worker', $5, $6, '{"order": 7}', 3, '{"team": "a"}', 1, 3, 1)`,
		id, f.project, string(state), reason, f.workflow, f.versions[code])
	require.NoError(f.t, err)
	if state == domain.RunStateRunning {
		_, err = testDB.Pool.Exec(f.ctx, `
			INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
			VALUES ($1, $2, 1, 1, interval '30 seconds', now())`, id, f.project)
		require.NoError(f.t, err)
	}
	return id
}

func (f *versionFixture) end(runID string, move store.WorkflowCallMove) store.WorkflowCallMove {
	f.t.Helper()
	got, err := mustStore(f.t).EndWorkflowCall(f.ctx, f.scope, store.WorkflowCallEnd{RunID: runID, Attempt: 1, Claim: 1},
		func(store.WorkflowCallState) store.WorkflowCallMove { return move })
	require.NoError(f.t, err)
	return got
}

type versionRunRow struct {
	state, versionID string
	nextRetry        *time.Time
	versionsGone     int
	versionHeld      bool
	attempt, alerts  int
}

func (f *versionFixture) read(runID string) versionRunRow {
	f.t.Helper()
	var row versionRunRow
	require.NoError(f.t, testDB.Pool.QueryRow(f.ctx, `
		SELECT r.state, r.version_id::text, r.next_retry_at, r.attempt,
			COALESCE(a.versions_gone, 0), COALESCE(a.version_held, false),
			(SELECT count(*) FROM event_outbox o WHERE o.aggregate_id = r.id::text AND o.topic = $2)
		FROM runs r LEFT JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
		WHERE r.id = $1`, runID, store.TopicWorkflowRunVersionHeld).Scan(
		&row.state, &row.versionID, &row.nextRetry, &row.attempt, &row.versionsGone, &row.versionHeld, &row.alerts))
	return row
}

// reclaim puts a queued run back to running under the next claim, as the queue would.
func (f *versionFixture) reclaim(runID string) {
	f.t.Helper()
	_, err := testDB.Pool.Exec(f.ctx, `UPDATE runs SET state = 'running', next_retry_at = NULL, ready_generation = 1 WHERE id = $1`, runID)
	require.NoError(f.t, err)
	_, err = testDB.Pool.Exec(f.ctx, `UPDATE run_attempts SET outcome = NULL, claim_generation = 1 WHERE run_id = $1`, runID)
	require.NoError(f.t, err)
}

func goneMove(code string, hold bool, now time.Time) store.WorkflowCallMove {
	if hold {
		return store.WorkflowCallMove{To: domain.RunStatePaused, VersionGone: &store.WorkflowVersionGone{CodeVersion: code, Hold: true}}
	}
	return store.WorkflowCallMove{
		To: domain.RunStateQueued, DueAt: new(now),
		VersionGone: &store.WorkflowVersionGone{CodeVersion: code, DueAt: func(gone int) time.Time {
			return now.Add(time.Duration(gone) * time.Hour)
		}},
	}
}

func TestWorkflowVersionGone(t *testing.T) {
	mustClean(t, context.Background())
	now := time.Now().UTC().Truncate(time.Second)

	t.Run("WFL-043 a run whose version is gone moves to the registered version that answers, at once", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
		id := f.run("v1", domain.RunStateRunning)
		move := f.end(id, goneMove("v2", false, now))
		assert.Equal(t, domain.RunStateQueued, move.To)
		assert.Nil(t, move.DueAt, "the named version answers, so the run is due at once")
		row := f.read(id)
		assert.Equal(t, "queued", row.state)
		assert.Equal(t, f.versions["v2"], row.versionID)
		assert.Nil(t, row.nextRetry)
		assert.Equal(t, 1, row.attempt, "version_gone spends no attempt")
		assert.Equal(t, 0, row.versionsGone)
		assert.Equal(t, 0, row.alerts)
	})

	t.Run("a version nobody registered keeps the pin and waits longer each time", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
		id := f.run("v1", domain.RunStateRunning)
		for gone := 1; gone <= 3; gone++ {
			move := f.end(id, goneMove("v9", false, now))
			require.NotNil(t, move.DueAt)
			assert.Equal(t, now.Add(time.Duration(gone)*time.Hour), *move.DueAt)
			row := f.read(id)
			assert.Equal(t, "queued", row.state)
			assert.Equal(t, f.versions["v1"], row.versionID, "the run stays pinned")
			assert.Equal(t, gone, row.versionsGone)
			assert.Equal(t, 1, row.attempt)
			f.reclaim(id)
		}
	})

	t.Run("an endpoint that names the version of the run itself does not move it", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
		id := f.run("v1", domain.RunStateRunning)
		move := f.end(id, goneMove("v1", false, now))
		require.NotNil(t, move.DueAt)
		assert.Equal(t, f.versions["v1"], f.read(id).versionID)
	})

	t.Run("hold pauses the run with one alert, and a registration of its version lets it go on", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		id := f.run("v1", domain.RunStateRunning)
		other := f.run("v1", domain.RunStatePaused) // paused by a person, not held.
		move := f.end(id, goneMove("v2", true, now))
		assert.Equal(t, domain.RunStatePaused, move.To)
		row := f.read(id)
		assert.Equal(t, "paused", row.state)
		assert.Equal(t, f.versions["v1"], row.versionID, "a held run is not moved")
		assert.True(t, row.versionHeld)
		assert.Equal(t, 1, row.alerts)
		assert.Equal(t, 1, row.attempt)

		foreign, err := store.NewProjectScope(testutil.ID("wfversion-other"))
		require.NoError(t, err)
		released, err := mustStore(t).ReleaseHeldWorkflowRuns(f.ctx, foreign, f.versions["v1"])
		require.NoError(t, err)
		assert.Zero(t, released, "another project releases nothing")
		released, err = mustStore(t).ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v2"])
		require.NoError(t, err)
		assert.Zero(t, released, "another version releases nothing")

		released, err = mustStore(t).ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.NoError(t, err)
		assert.Equal(t, 1, released)
		row = f.read(id)
		assert.Equal(t, "queued", row.state)
		assert.False(t, row.versionHeld)
		assert.Equal(t, "paused", f.read(other).state, "a run a person paused stays paused")
	})
}

func TestWorkflowEndCountsJournal(t *testing.T) {
	mustClean(t, context.Background())
	f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
	id := f.run("v1", domain.RunStateRunning)
	for i, name := range []string{"a", "b"} {
		_, err := testDB.Pool.Exec(f.ctx, `
			INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state)
			VALUES ($1, $2, $3, 0, 1, '', $4, 'run', 'completed')`, id, domain.StepKey("", name, 0), f.project, name)
		require.NoError(t, err, i)
	}
	var seen store.WorkflowCallState
	_, err := mustStore(t).EndWorkflowCall(f.ctx, f.scope, store.WorkflowCallEnd{RunID: id, Attempt: 1, Claim: 1, CountRows: true},
		func(state store.WorkflowCallState) store.WorkflowCallMove {
			seen = state
			return store.WorkflowCallMove{}
		})
	require.NoError(t, err)
	assert.Equal(t, 2, seen.Rows, "WFL-036 the end of a completed call sees every row of the journal")
}

func TestReplayWorkflowDeadLetter(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	// create inserts the new run in the transaction of the replay, as the trigger of workflow runs does.
	var created int
	create := func(ctx context.Context, tx store.DBTX, source store.WorkflowReplaySource) (string, error) {
		created++
		id := newID()
		_, err := tx.Exec(ctx, `
			INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, payload, priority, tags,
				replay_of_run_id, triggered_by)
			VALUES ($1, $2, 'workflow', 'queued', 'worker', $3, $4, $5, $6, $7, $8, 'replay')`,
			id, source.ProjectID, source.WorkflowID, source.VersionID, []byte(source.Payload), source.Priority,
			[]byte(source.Tags), source.RunID)
		return id, err
	}

	for _, tc := range []struct{ row, name, onVersion string }{
		{"WFL-040", "after a fix, on the version that is current now", "v1"},
		{"WFL-041", "on the same version", "v2"},
	} {
		t.Run(tc.row+" a replay "+tc.name+" is a new linked run with the same input, and the dead letter stays", func(t *testing.T) {
			f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
			old := f.run(tc.onVersion, domain.RunStateDeadLetter)
			created = 0
			replay, err := q.ReplayWorkflowDeadLetter(ctx, f.scope, old, create)
			require.NoError(t, err)
			assert.True(t, replay.Created)
			assert.Equal(t, f.workflow, replay.WorkflowID)

			var (
				state, version, linked string
				payload, tags          json.RawMessage
				priority               int
			)
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT state, version_id::text, replay_of_run_id::text, payload, tags, priority FROM runs WHERE id = $1`,
				replay.RunID).Scan(&state, &version, &linked, &payload, &tags, &priority))
			assert.Equal(t, "queued", state)
			assert.Equal(t, f.versions["v2"], version, "the replay starts on the current version")
			assert.Equal(t, old, linked)
			assert.JSONEq(t, `{"order": 7}`, string(payload))
			assert.JSONEq(t, `{"team": "a"}`, string(tags))
			assert.Equal(t, 3, priority)
			assert.Equal(t, "dead_letter", f.read(old).state, "the old run never changes")

			again, err := q.ReplayWorkflowDeadLetter(ctx, f.scope, old, create)
			require.NoError(t, err)
			assert.False(t, again.Created, "a repeat of the request gets the first run")
			assert.Equal(t, replay.RunID, again.RunID)
			assert.Equal(t, 1, created, "one run for each dead letter")
		})
	}

	t.Run("a run that is not a dead letter, or of another project, is not replayed", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
		running := f.run("v1", domain.RunStateRunning)
		_, err := q.ReplayWorkflowDeadLetter(ctx, f.scope, running, create)
		require.ErrorIs(t, err, store.ErrRunConflict)

		dead := f.run("v1", domain.RunStateDeadLetter)
		foreign, err := store.NewProjectScope(testutil.ID("wfversion-foreign"))
		require.NoError(t, err)
		_, err = q.ReplayWorkflowDeadLetter(ctx, foreign, dead, create)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	})

	t.Run("a disabled workflow starts no replay", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
		dead := f.run("v1", domain.RunStateDeadLetter)
		_, err := testDB.Pool.Exec(ctx, `UPDATE workflows SET enabled = false WHERE id = $1`, f.workflow)
		require.NoError(t, err)
		_, err = q.ReplayWorkflowDeadLetter(ctx, f.scope, dead, create)
		require.ErrorIs(t, err, store.ErrWorkflowNotReplayable)
	})
}
