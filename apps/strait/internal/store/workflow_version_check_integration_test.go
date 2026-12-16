//go:build integration

package store_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// The tests of code versions record each run they drive in the names of specs/workflowversion and check the
// recording with everystate conform (conformVersion). The model has one run, the codes Old and a second
// version, and these variables a test can read from the database:
//
//	run      the state of the run
//	pin      1 or 2: the version the run is pinned to
//	live     a call holds the run
//	journal  the model names of the saved steps
//	empty    calls in a row that saved nothing: the attempt of the run, less 1
//	changed  the run ended with code_changed
//	copies   for each request to replay, 1 once it has its run
//	deployed, up  the newest version and the versions that answer, which the test sets
//
// A row of the journal is inserted where the save of a call would write it; the steps of the model a
// test drives are the end of a call, the release of held runs and the replay.

// versionFixture is a workflow with code versions and runs inserted as rows, the way the trigger and a claim leave
// them, so these tests need neither.
type versionFixture struct {
	t        *testing.T
	ctx      context.Context
	project  string
	scope    store.ProjectScope
	workflow string
	versions map[string]string // code version -> id
	pins     map[string]int    // version id -> its number in the model
}

func newVersionFixture(t *testing.T, policy domain.VersionGonePolicy, codeVersions ...string) *versionFixture {
	t.Helper()
	ctx := context.Background()
	f := &versionFixture{t: t, ctx: ctx, project: newID(), versions: map[string]string{}, pins: map[string]int{}}
	var err error
	f.scope, err = store.NewProjectScope(f.project)
	require.NoError(t, err)
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		INSERT INTO workflows (project_id, slug, version_gone_policy) VALUES ($1, 'orders', $2) RETURNING id::text`,
		f.project, string(policy)).Scan(&f.workflow))
	for _, code := range codeVersions {
		f.register(code)
	}
	return f
}

// register adds a code version and makes it current, as a registration does.
func (f *versionFixture) register(code string) string {
	f.t.Helper()
	hash := sha256.Sum256([]byte(code))
	var id string
	require.NoError(f.t, testDB.Pool.QueryRow(f.ctx, `
		INSERT INTO workflow_versions (project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version)
		VALUES ($1, $2, $3, $4, 'orders', 3, 'worker', 'default', '1.0') RETURNING id::text`,
		f.project, f.workflow, code, hash[:]).Scan(&id))
	f.versions[code] = id
	f.pins[id] = len(f.pins) + 1
	_, err := testDB.Pool.Exec(f.ctx, `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, f.workflow, id)
	require.NoError(f.t, err)
	return id
}

// modelRun is one run of the workflow and its recording.
type modelRun struct {
	f     *versionFixture
	id    string
	rec   *wftrace.Recorder
	names map[uuid.UUID]string // step key -> model name
}

// start inserts a run on version code as a claim leaves it, running with its attempt open, and records the
// first state of the model and the Claim.
func (f *versionFixture) start(code string) *modelRun {
	f.t.Helper()
	m := &modelRun{f: f, id: newID(), names: map[uuid.UUID]string{}}
	_, err := testDB.Pool.Exec(f.ctx, `
		INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, payload,
			priority, tags, attempt, max_attempts, ready_generation)
		VALUES ($1, $2, 'workflow', 'running', 'worker', $3, $4, '{"order": 7}', 3, '{"team": "a"}', 1, 3, 1)`,
		m.id, f.project, f.workflow, f.versions[code])
	require.NoError(f.t, err)
	_, err = testDB.Pool.Exec(f.ctx, `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		VALUES ($1, $2, 1, 1, interval '30 seconds', now())`, m.id, f.project)
	require.NoError(f.t, err)
	m.rec = wftrace.New(wftrace.Vars{},
		wftrace.Run("queued"), wftrace.Set("pin", 1), wftrace.Set("live", false), wftrace.Set("journal", []string{}),
		wftrace.Set("empty", 0), wftrace.Set("changed", false), wftrace.Set("copies", map[string]any{"1": 0, "2": 0}),
		wftrace.Set("deployed", 1), wftrace.Set("up", []int{1}))
	m.record("Claim", nil)
	return m
}

// observe reads the variables of the model from the database.
func (m *modelRun) observe() []wftrace.Change {
	m.f.t.Helper()
	var (
		state, version string
		reason         *string
		attempt        int
	)
	require.NoError(m.f.t, testDB.Pool.QueryRow(m.f.ctx,
		`SELECT state, version_id::text, failure_reason, attempt FROM runs WHERE id = $1`, m.id).Scan(&state, &version, &reason, &attempt))
	rows, err := testDB.Pool.Query(m.f.ctx, `SELECT step_key FROM workflow_run_steps WHERE run_id = $1`, m.id)
	require.NoError(m.f.t, err)
	journal := []string{}
	for rows.Next() {
		var key uuid.UUID
		require.NoError(m.f.t, rows.Scan(&key))
		journal = append(journal, m.names[key])
	}
	require.NoError(m.f.t, rows.Err())
	return []wftrace.Change{
		wftrace.Run(state), wftrace.Set("pin", m.f.pins[version]), wftrace.Set("live", state == "running"),
		wftrace.Set("journal", journal), wftrace.Set("empty", attempt-1),
		wftrace.Set("changed", reason != nil && *reason == string(domain.FailureReasonCodeChanged)),
	}
}

// record records one step of the model with the state the database has after it.
func (m *modelRun) record(action string, params []any, extra ...wftrace.Change) {
	m.f.t.Helper()
	require.NoError(m.f.t, m.rec.Record(action, params, append(m.observe(), extra...)...))
}

// save inserts the journal row of a step of the model, where the save of the claim writes it. name is the model
// name: a step of the main branch, or label under the race r, as "r/x".
func (m *modelRun) save(name string) {
	m.f.t.Helper()
	branch, step := "", name
	if len(name) > 2 && name[:2] == "r/" {
		branch, step = "r:0:"+name[2:], name[2:]
	}
	key := domain.StepKey(branch, step, 0)
	m.names[key] = name
	_, err := testDB.Pool.Exec(m.f.ctx, `
		INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state)
		VALUES ($1, $2, $3, 0, 1, $4, $5, 'run', 'completed')`, m.id, key, m.f.project, branch, step)
	require.NoError(m.f.t, err)
	// Save(n) is a step of the model under an existential, which conform does not name: the line holds the state
	// after the save and lets the checker find the step.
	require.NoError(m.f.t, m.rec.See(m.observe()...))
}

// deploy records a deploy after which only the new version answers.
func (m *modelRun) deploy() {
	m.f.t.Helper()
	m.record("Deploy", nil, wftrace.Set("deployed", 2), wftrace.Set("up", []int{2}))
}

// registered records the registration of v2, which the fixture made before the run started. Register(v) of the
// model needs the deploy first, and the run cannot tell the two orders apart: it reads only its pin.
func (m *modelRun) registered() {
	m.f.t.Helper()
	m.record("Register", []any{2}, wftrace.Set("deployed", 2), wftrace.Set("up", []int{2}))
}

// reclaim puts a queued run back to running under its next claim, as the queue does, and records the Claim.
func (m *modelRun) reclaim() {
	m.f.t.Helper()
	_, err := testDB.Pool.Exec(m.f.ctx, `UPDATE runs SET state = 'running', next_retry_at = NULL, ready_generation = 1 WHERE id = $1`, m.id)
	require.NoError(m.f.t, err)
	_, err = testDB.Pool.Exec(m.f.ctx, `UPDATE run_attempts SET outcome = NULL, claim_generation = 1 WHERE run_id = $1`, m.id)
	require.NoError(m.f.t, err)
	m.record("Claim", nil)
}

// endCall ends the call of the claim with end, through the engine and the store, as the engine ends a call.
func (m *modelRun) endCall(end workflows.CallEnd) store.WorkflowCallMove {
	m.f.t.Helper()
	run, err := mustStore(m.f.t).GetWorkflowCallRun(m.f.ctx, m.id)
	require.NoError(m.f.t, err)
	return m.endCallOf(run, end)
}

// endCallOf ends the call that read run when it started with end, as endCall does.
func (m *modelRun) endCallOf(run *store.WorkflowCallRun, end workflows.CallEnd) store.WorkflowCallMove {
	m.f.t.Helper()
	move, err := m.endCallOfErr(run, end)
	require.NoError(m.f.t, err)
	return move
}

func (m *modelRun) endCallOfErr(run *store.WorkflowCallRun, end workflows.CallEnd) (store.WorkflowCallMove, error) {
	engine, err := workflows.NewEngine(mustStore(m.f.t), workflows.EngineConfig{
		RunTokenKey: "a key of the tests of code versions, long enough",
		Client:      &http.Client{Transport: http.DefaultTransport},
	})
	if err != nil {
		return store.WorkflowCallMove{}, err
	}
	return engine.End(m.f.ctx, m.f.scope, run, end)
}

func versionGoneEnd(code string) workflows.CallEnd {
	return workflows.CallEnd{Refusal: &workflows.Refusal{Protocol: workflows.ProtocolVersion, Refusal: workflows.RefusalVersionGone, CodeVersion: code}}
}

func (m *modelRun) read() versionRunRow {
	m.f.t.Helper()
	var row versionRunRow
	require.NoError(m.f.t, testDB.Pool.QueryRow(m.f.ctx, `
		SELECT r.state, r.version_id::text, r.next_retry_at, r.attempt,
			COALESCE(a.versions_gone, 0), COALESCE(a.version_held, false),
			(SELECT count(*) FROM event_outbox o WHERE o.aggregate_id = r.id::text AND o.topic = $2)
		FROM runs r LEFT JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
		WHERE r.id = $1`, m.id, store.TopicWorkflowRunVersionHeld).Scan(
		&row.state, &row.versionID, &row.nextRetry, &row.attempt, &row.versionsGone, &row.versionHeld, &row.alerts))
	return row
}

type versionRunRow struct {
	state, versionID string
	nextRetry        *time.Time
	versionsGone     int
	versionHeld      bool
	attempt, alerts  int
}

// deadLetter drives a run on v1 into the dead letter queue by the way the model has: it saves a, the race and
// b on the old code, its version goes, it moves to v2, and the code of v2 no longer has b.
func (f *versionFixture) deadLetter() *modelRun {
	f.t.Helper()
	m := f.start("v1")
	for _, step := range []string{"a", "r/x", "r", "b"} {
		m.save(step)
	}
	m.deploy()
	m.registered()
	m.endCall(versionGoneEnd("v2"))
	m.record("Gone", nil)
	m.reclaim()
	move := m.endCall(workflows.CallEnd{Outcome: &workflows.Outcome{Protocol: workflows.ProtocolVersion, Outcome: workflows.OutcomeCodeChanged}})
	require.Equal(f.t, domain.RunStateDeadLetter, move.To)
	m.record("CodeChanged", nil)
	return m
}

func TestConform_WorkflowVersionGone(t *testing.T) {
	mustClean(t, context.Background())

	t.Run("WFL-043 a run whose version is gone moves to the registered version that answers, at once", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
		m := f.start("v1")
		m.save("a")
		m.deploy()
		m.registered()
		move := m.endCall(versionGoneEnd("v2"))
		m.record("Gone", nil)
		assert.Equal(t, domain.RunStateQueued, move.To)
		assert.Nil(t, move.DueAt, "the named version answers, so the run is due at once")
		row := m.read()
		assert.Equal(t, "queued", row.state)
		assert.Equal(t, f.versions["v2"], row.versionID)
		assert.Nil(t, row.nextRetry)
		assert.Equal(t, 1, row.attempt, "version_gone spends no attempt")
		assert.Equal(t, 0, row.versionsGone)
		assert.Equal(t, 0, row.alerts)
		m.reclaim()
		conformVersion(t, m.rec, "WorkflowVersion.cfg")
	})

	t.Run("WFL-036 code that returns before rows it never met ends code_changed, also on the version it moved to", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
		m := f.start("v1")
		for _, step := range []string{"a", "r/x", "r", "b"} {
			m.save(step)
		}
		m.deploy()
		m.registered()
		m.endCall(versionGoneEnd("v2"))
		m.record("Gone", nil)
		m.reclaim()
		// The code of v2 ends after the race: it met a, the race and its winner, and answers completed.
		move := m.endCall(workflows.CallEnd{Outcome: &workflows.Outcome{
			Protocol: workflows.ProtocolVersion, Outcome: workflows.OutcomeCompleted, Met: new(3), Output: json.RawMessage(`{}`),
		}})
		assert.Equal(t, domain.RunStateDeadLetter, move.To)
		assert.Equal(t, domain.FailureReasonCodeChanged, move.Reason)
		m.record("CodeChanged", nil)
		row := m.read()
		assert.Equal(t, "dead_letter", row.state)
		assert.Equal(t, 1, row.attempt, "a code change spends no attempt")
		conformVersion(t, m.rec, "WorkflowVersionShorter.cfg")
	})

	t.Run("hold pauses the run with one alert, and a registration of its version lets it go on", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		m := f.start("v1")
		m.save("a")
		m.deploy()
		move := m.endCall(versionGoneEnd("v2"))
		m.record("Gone", nil)
		assert.Equal(t, domain.RunStatePaused, move.To)
		row := m.read()
		assert.Equal(t, "paused", row.state)
		assert.Equal(t, f.versions["v1"], row.versionID, "a held run is not moved")
		assert.True(t, row.versionHeld)
		assert.Equal(t, 1, row.alerts)
		assert.Equal(t, 1, row.attempt)

		// A run a person paused is not held.
		other := newID()
		_, err := testDB.Pool.Exec(f.ctx, `
			INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id)
			VALUES ($1, $2, 'workflow', 'paused', 'worker', $3, $4)`, other, f.project, f.workflow, f.versions["v1"])
		require.NoError(t, err)

		q := mustStore(t)
		foreign, err := store.NewProjectScope(newID())
		require.NoError(t, err)
		released, err := q.ReleaseHeldWorkflowRuns(f.ctx, foreign, f.versions["v1"])
		require.NoError(t, err)
		assert.Zero(t, released, "another project releases nothing")
		released, err = q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v2"])
		require.NoError(t, err)
		assert.Zero(t, released, "another version releases nothing")
		require.NoError(t, m.rec.See(m.observe()...))

		// The deploy brings v1 back.
		released, err = q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.NoError(t, err)
		assert.Equal(t, 1, released)
		// The registration of v1 is Register(1) of the model, which releases the held run.
		m.record("Register", []any{1}, wftrace.Set("deployed", 2), wftrace.Set("up", []int{1, 2}))
		row = m.read()
		assert.Equal(t, "queued", row.state)
		assert.False(t, row.versionHeld)
		var otherState string
		require.NoError(t, testDB.Pool.QueryRow(f.ctx, `SELECT state FROM runs WHERE id = $1`, other).Scan(&otherState))
		assert.Equal(t, "paused", otherState, "a run a person paused stays paused")
		conformVersion(t, m.rec, "WorkflowVersionHold.cfg")
	})

	t.Run("a resume by hand clears the hold, so a registration leaves a later pause by a person", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		m := f.start("v1")
		m.save("a")
		m.deploy()
		require.Equal(t, domain.RunStatePaused, m.endCall(versionGoneEnd("v2")).To)
		m.record("Gone", nil)
		require.True(t, m.read().versionHeld)

		q := mustStore(t)
		resumed, err := q.ResumeWorkflowRun(f.ctx, f.scope, m.id, nil)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateQueued, resumed.To)
		m.record("Release", nil)
		assert.False(t, m.read().versionHeld, "the resume ends the hold it resumed from")

		paused, err := q.PauseWorkflowRun(f.ctx, f.scope, m.id)
		require.NoError(t, err)
		require.Equal(t, domain.RunStatePaused, paused.To)
		m.record("PersonPause", nil)

		// The endpoint of v1 registers again: the pause of the person is not the hold.
		released, err := q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.NoError(t, err)
		assert.Zero(t, released)
		m.record("Register", []any{1}, wftrace.Set("up", []int{1, 2}))
		assert.Equal(t, "paused", m.read().state, "only a person ends a pause by a person")
		conformVersion(t, m.rec, "WorkflowVersionHold.cfg")
	})
}

// TestConform_WorkflowVersionGoneUnknown covers an endpoint that names a version nobody registered, or the version of
// the run itself. Recorded against specs/workflowversion: Gone names the Unknown version, or the pin, and the
// pin stays (protocol.md rule 19).
func TestConform_WorkflowVersionGoneUnknown(t *testing.T) {
	mustClean(t, context.Background())
	now := time.Now().UTC().Truncate(time.Second)
	gone := func(code string) store.WorkflowCallMove {
		return store.WorkflowCallMove{
			To: domain.RunStateQueued, DueAt: new(now),
			VersionGone: &store.WorkflowVersionGone{CodeVersion: code, DueAt: func(gone int) time.Time {
				return now.Add(time.Duration(gone) * time.Hour)
			}},
		}
	}
	end := func(f *versionFixture, m *modelRun, move store.WorkflowCallMove) store.WorkflowCallMove {
		got, err := mustStore(t).EndWorkflowCall(f.ctx, f.scope, store.WorkflowCallEnd{RunID: m.id, Attempt: 1, Claim: 1},
			func(store.WorkflowCallState) store.WorkflowCallMove { return move })
		require.NoError(t, err)
		return got
	}

	t.Run("a version nobody registered keeps the pin and waits longer each time", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
		m := f.start("v1")
		m.deploy()
		for answer := 1; answer <= 3; answer++ {
			move := end(f, m, gone("v9"))
			m.record("Gone", nil)
			require.NotNil(t, move.DueAt)
			assert.Equal(t, now.Add(time.Duration(answer)*time.Hour), *move.DueAt)
			row := m.read()
			assert.Equal(t, "queued", row.state)
			assert.Equal(t, f.versions["v1"], row.versionID, "the run stays pinned")
			assert.Equal(t, answer, row.versionsGone)
			assert.Equal(t, 1, row.attempt)
			m.reclaim()
		}
		conformVersion(t, m.rec, "WorkflowVersion.cfg")
	})

	t.Run("an endpoint that names the version of the run itself does not move it", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
		m := f.start("v1")
		m.deploy()
		move := end(f, m, gone("v1"))
		m.record("Gone", nil)
		require.NotNil(t, move.DueAt)
		assert.Equal(t, f.versions["v1"], m.read().versionID)
		conformVersion(t, m.rec, "WorkflowVersion.cfg")
	})
}

func TestConform_WorkflowEndCountsJournal(t *testing.T) {
	mustClean(t, context.Background())
	f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
	m := f.start("v1")
	m.save("a")
	m.save("r/x")
	var seen store.WorkflowCallState
	_, err := mustStore(t).EndWorkflowCall(f.ctx, f.scope, store.WorkflowCallEnd{RunID: m.id, Attempt: 1, Claim: 1, CountRows: true},
		func(state store.WorkflowCallState) store.WorkflowCallMove {
			seen = state
			return store.WorkflowCallMove{}
		})
	require.NoError(t, err)
	assert.Equal(t, 2, seen.Rows, "WFL-036 the end of a completed call sees every row of the journal")
	require.NoError(t, m.rec.See(m.observe()...), "an end that moves nothing changes nothing")
	conformVersion(t, m.rec, "WorkflowVersion.cfg")
}

func TestConform_ReplayWorkflowDeadLetter(t *testing.T) {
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

	for _, tc := range []struct {
		row, name string
		fixed     bool
	}{
		{"WFL-040", "after a fix, on the version that is current now", true},
		{"WFL-041", "on the version of the dead letter", false},
	} {
		t.Run(tc.row+" a replay "+tc.name+" is a new linked run with the same input, and the dead letter stays", func(t *testing.T) {
			f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
			m := f.deadLetter()
			current := f.versions["v2"]
			if tc.fixed {
				// A build that is not in the model: its versions stop at two.
				current = f.register("v3")
			}
			created = 0
			replay, err := q.ReplayWorkflowDeadLetter(ctx, f.scope, m.id, nil, create)
			require.NoError(t, err)
			assert.True(t, replay.Created)
			assert.Equal(t, f.workflow, replay.WorkflowID)
			m.record("Replay", []any{1}, wftrace.SetKey("copies", "1", 1))

			var (
				state, version, linked string
				payload, tags          json.RawMessage
				priority               int
			)
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT state, version_id::text, replay_of_run_id::text, payload, tags, priority FROM runs WHERE id = $1`,
				replay.RunID).Scan(&state, &version, &linked, &payload, &tags, &priority))
			assert.Equal(t, "queued", state)
			assert.Equal(t, current, version, "the replay starts on the current version")
			assert.Equal(t, m.id, linked)
			assert.JSONEq(t, `{"order": 7}`, string(payload))
			assert.JSONEq(t, `{"team": "a"}`, string(tags))
			assert.Equal(t, 3, priority)
			assert.Equal(t, "dead_letter", m.read().state, "the old run never changes")

			// The answer was lost and the request comes again; then a second person asks.
			for request := 1; request <= 2; request++ {
				again, err := q.ReplayWorkflowDeadLetter(ctx, f.scope, m.id, nil, create)
				require.NoError(t, err)
				assert.False(t, again.Created, "a repeat gets the first run")
				assert.Equal(t, replay.RunID, again.RunID)
				m.record("Replay", []any{request}, wftrace.SetKey("copies", "1", 1), wftrace.SetKey("copies", "2", request-1))
			}
			assert.Equal(t, 1, created, "one run for each dead letter")
			conformVersion(t, m.rec, "WorkflowVersion.cfg")
		})
	}

	t.Run("a run that is not a dead letter, or of another project, is not replayed", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
		running := f.start("v1")
		_, err := q.ReplayWorkflowDeadLetter(ctx, f.scope, running.id, nil, create)
		require.ErrorIs(t, err, store.ErrRunConflict)
		require.NoError(t, running.rec.See(running.observe()...))
		conformVersion(t, running.rec, "WorkflowVersion.cfg")

		dead := f.deadLetter()
		foreign, err := store.NewProjectScope(testutil.ID("wfversion-foreign"))
		require.NoError(t, err)
		_, err = q.ReplayWorkflowDeadLetter(ctx, foreign, dead.id, nil, create)
		require.ErrorIs(t, err, store.ErrRunNotFound)
		require.NoError(t, dead.rec.See(dead.observe()...))
		conformVersion(t, dead.rec, "WorkflowVersion.cfg")
	})

	t.Run("a replay counts against the run quotas as a trigger does, and a repeat of one takes no quota", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
		dead := f.deadLetter()
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO project_settings (project_id) VALUES ($1) ON CONFLICT DO NOTHING`, f.project)
		require.NoError(t, err)
		quota := &store.ProjectQuota{MaxQueuedRuns: 1}
		admit := func(ctx context.Context, tx store.DBTX, projectID string) error {
			return runs.Admission{}.GuardProject(ctx, tx, projectID, quota)
		}
		queued := newID()
		_, err = testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, triggered_by)
			VALUES ($1, $2, 'workflow', 'queued', 'worker', $3, $4, 'api')`, queued, f.project, f.workflow, f.versions["v1"])
		require.NoError(t, err)

		created = 0
		_, err = q.ReplayWorkflowDeadLetter(ctx, f.scope, dead.id, admit, create)
		require.ErrorIs(t, err, runs.ErrQueuedQuota, "the project holds its one queued run")
		assert.Zero(t, created)
		require.NoError(t, dead.rec.See(dead.observe()...), "a refused replay changes nothing")

		_, err = testDB.Pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, queued)
		require.NoError(t, err)
		replay, err := q.ReplayWorkflowDeadLetter(ctx, f.scope, dead.id, admit, create)
		require.NoError(t, err)
		require.True(t, replay.Created)
		dead.record("Replay", []any{1}, wftrace.SetKey("copies", "1", 1))

		// The replay is the queued run at the quota now; its answer was lost and the request comes again.
		again, err := q.ReplayWorkflowDeadLetter(ctx, f.scope, dead.id, admit, create)
		require.NoError(t, err)
		assert.False(t, again.Created)
		assert.Equal(t, replay.RunID, again.RunID)
		assert.Equal(t, f.workflow, again.WorkflowID)
		dead.record("Replay", []any{1}, wftrace.SetKey("copies", "1", 1))
		assert.Equal(t, 1, created)
		conformVersion(t, dead.rec, "WorkflowVersion.cfg")
	})

	t.Run("a disabled workflow starts no replay", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
		dead := f.deadLetter()
		_, err := testDB.Pool.Exec(ctx, `UPDATE workflows SET enabled = false WHERE id = $1`, f.workflow)
		require.NoError(t, err)
		_, err = q.ReplayWorkflowDeadLetter(ctx, f.scope, dead.id, nil, create)
		require.ErrorIs(t, err, store.ErrWorkflowNotReplayable)
		require.NoError(t, dead.rec.See(dead.observe()...))
		conformVersion(t, dead.rec, "WorkflowVersion.cfg")
	})
}

// A run that a registration releases is queued with its ready event in the same transaction, so it never waits for
// the reconciler of the queue; an announcement that fails leaves the run held.
func TestConform_ReleaseHeldWorkflowRunsAnnouncesThem(t *testing.T) {
	mustClean(t, context.Background())

	hold := func(t *testing.T) (*versionFixture, *modelRun) {
		t.Helper()
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		m := f.start("v1")
		m.deploy()
		require.Equal(t, domain.RunStatePaused, m.endCall(versionGoneEnd("v2")).To)
		return f, m
	}

	t.Run("the released run is announced inside the release", func(t *testing.T) {
		f, m := hold(t)
		q := mustStore(t)
		var announced []string
		q.SetWorkflowQueuedAnnouncer(store.WorkflowAnnounceFunc(func(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
			for _, run := range runs {
				// The transaction of the release sees the run queued: the event goes out with the move.
				var state string
				if err := tx.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, run.ID).Scan(&state); err != nil {
					return err
				}
				announced = append(announced, run.ID+":"+state)
			}
			return nil
		}))
		released, err := q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.NoError(t, err)
		assert.Equal(t, 1, released)
		assert.Equal(t, []string{m.id + ":queued"}, announced)
		row := m.read()
		assert.Equal(t, "queued", row.state)
		assert.False(t, row.versionHeld)
	})

	t.Run("a route not set up rolls the release back, and it runs again once the route is", func(t *testing.T) {
		f, m := hold(t)
		q := mustStore(t)
		announcer := &coldRouteAnnouncer{}
		q.SetWorkflowQueuedAnnouncer(announcer)
		released, err := q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.NoError(t, err)
		assert.Equal(t, 1, released)
		assert.Equal(t, 2, announcer.passes, "the first pass found the route cold and rolled back")
		assert.Equal(t, []string{"http"}, announcer.prepared)
		require.Len(t, announcer.announced, 1)
		assert.Equal(t, m.id, announcer.announced[0].ID)
		row := m.read()
		assert.Equal(t, "queued", row.state)
		assert.False(t, row.versionHeld)
	})

	t.Run("an announcement that fails leaves the run held", func(t *testing.T) {
		f, m := hold(t)
		q := mustStore(t)
		q.SetWorkflowQueuedAnnouncer(store.WorkflowAnnounceFunc(func(context.Context, store.DBTX, []*domain.JobRun) error {
			return errors.New("the queue refused the events")
		}))
		_, err := q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.Error(t, err)
		row := m.read()
		assert.Equal(t, "paused", row.state)
		assert.True(t, row.versionHeld, "the next registration releases it")
	})
}

// holdRuns inserts n runs of version code that the hold policy paused, as the end of a call with version_gone
// leaves them, and returns their ids.
func (f *versionFixture) holdRuns(n int, code string) []string {
	f.t.Helper()
	rows, err := testDB.Pool.Query(f.ctx, `
		INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, attempt, max_attempts,
			ready_generation)
		SELECT uuidv7(), $1, 'workflow', 'paused', 'worker', $2, $3, 1, 3, 1 FROM generate_series(1, $4::int)
		RETURNING id::text`, f.project, f.workflow, f.versions[code], n)
	require.NoError(f.t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(f.t, err)
	_, err = testDB.Pool.Exec(f.ctx, `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, version_held,
			versions_gone)
		SELECT id, project_id, 1, 1, interval '30 seconds', true, 1 FROM runs WHERE id = ANY($1::uuid[])`, ids)
	require.NoError(f.t, err)
	return ids
}

// newReleaseRecorder records against specs/workflowrelease: count runs, all queued, and one registration, idle.
func newReleaseRecorder(count int) *wftrace.Recorder {
	state, held, pausedBy, calling, seen := map[string]any{}, map[string]any{}, map[string]any{}, map[string]any{}, map[string]any{}
	for i := 1; i <= count; i++ {
		n := strconv.Itoa(i)
		state[n], held[n], pausedBy[n], calling[n], seen[n] = "queued", false, "none", false, "hold"
	}
	return wftrace.New(wftrace.Vars{},
		wftrace.Set("state", state), wftrace.Set("held", held), wftrace.Set("pausedBy", pausedBy),
		wftrace.Set("pc", map[string]any{"1": "idle"}), wftrace.Set("kills", 0), wftrace.Set("pauses", 0),
		wftrace.Set("policy", "hold"), wftrace.Set("wide", map[string]any{"1": false}),
		wftrace.Set("calling", calling), wftrace.Set("seen", seen), wftrace.Set("last", 0))
}

// recordHeld records the call of run n that read hold and ended with version_gone under hold, as holdRuns leaves
// the run.
func recordHeld(t *testing.T, rec *wftrace.Recorder, n int) {
	t.Helper()
	key := strconv.Itoa(n)
	record(t, rec, "CallStart", []any{n}, wftrace.SetKey("calling", key, true), wftrace.SetKey("seen", key, "hold"))
	record(t, rec, "Gone", []any{n}, wftrace.SetKey("calling", key, false),
		wftrace.SetKey("state", key, "paused"), wftrace.SetKey("held", key, true), wftrace.SetKey("pausedBy", key, "hold"))
}

// One registration releases every held run of its version, in batches of their own transactions: it may be the
// last registration, and a held run that it leaves stays paused until a person resumes it.
func TestConform_WFL239_ReleaseHeldWorkflowRunsReleasesEveryBatch(t *testing.T) {
	mustClean(t, context.Background())

	release := func(t *testing.T, f *versionFixture) (released int, batches []int) {
		t.Helper()
		q := mustStore(t)
		q.SetWorkflowQueuedAnnouncer(store.WorkflowAnnounceFunc(func(_ context.Context, _ store.DBTX, runs []*domain.JobRun) error {
			batches = append(batches, len(runs))
			return nil
		}))
		released, err := q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.NoError(t, err)
		return released, batches
	}
	stillHeld := func(t *testing.T, f *versionFixture) (paused, held int) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(f.ctx, `
			SELECT count(*) FILTER (WHERE r.state = 'paused'), count(*) FILTER (WHERE a.version_held)
			FROM runs r JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
			WHERE r.definition_id = $1`, f.workflow).Scan(&paused, &held))
		return paused, held
	}

	t.Run("more held runs than one batch moves are all released by one registration", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		f.holdRuns(1001, "v1")
		released, batches := release(t, f)
		assert.Equal(t, 1001, released)
		assert.Equal(t, []int{500, 500, 1}, batches, "each batch is announced in its own transaction")
		paused, held := stillHeld(t, f)
		assert.Zero(t, paused, "no held run waits for another registration")
		assert.Zero(t, held)
	})

	t.Run("a release whose last batch is full looks once more and finds none", func(t *testing.T) {
		store.SetReleaseBatchSizeForTest(t, 3)
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		f.holdRuns(6, "v1")
		released, batches := release(t, f)
		assert.Equal(t, 6, released)
		assert.Equal(t, []int{3, 3}, batches)
		paused, held := stillHeld(t, f)
		assert.Zero(t, paused)
		assert.Zero(t, held)
	})

	// Recorded against specs/workflowrelease (WorkflowReleaseConform.cfg): three runs, batches of two, one
	// registration. Each Batch is recorded inside the transaction of its batch, as the announcement sees it.
	t.Run("the batches of one registration conform to the model of the release", func(t *testing.T) {
		store.SetReleaseBatchSizeForTest(t, 2)
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		ids := f.holdRuns(3, "v1")
		model := map[string]string{}
		rec := newReleaseRecorder(len(ids))
		for i, id := range ids {
			model[id] = strconv.Itoa(i + 1)
			recordHeld(t, rec, i+1)
		}
		record(t, rec, "Start", []any{1}, wftrace.SetKey("pc", "1", "loop"), wftrace.Set("last", 1))

		q := mustStore(t)
		q.SetWorkflowQueuedAnnouncer(store.WorkflowAnnounceFunc(func(_ context.Context, _ store.DBTX, runs []*domain.JobRun) error {
			changes := make([]wftrace.Change, 0, 1+3*len(runs))
			changes = append(changes, wftrace.SetKey("pc", "1", lo.Ternary(len(runs) == 2, "loop", "done")))
			for _, run := range runs {
				n := model[run.ID]
				changes = append(changes, wftrace.SetKey("state", n, "queued"), wftrace.SetKey("held", n, false),
					wftrace.SetKey("pausedBy", n, "none"))
			}
			return rec.Record("Batch", []any{1}, changes...)
		}))
		released, err := q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.NoError(t, err)
		assert.Equal(t, 3, released)
		paused, held := stillHeld(t, f)
		assert.Zero(t, paused)
		assert.Zero(t, held)
		conformRelease(t, rec, "WorkflowReleaseConform.cfg")
	})

	t.Run("a batch that fails keeps the batches before it and leaves its own runs held", func(t *testing.T) {
		store.SetReleaseBatchSizeForTest(t, 3)
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		f.holdRuns(7, "v1")
		q := mustStore(t)
		calls := 0
		q.SetWorkflowQueuedAnnouncer(store.WorkflowAnnounceFunc(func(context.Context, store.DBTX, []*domain.JobRun) error {
			calls++
			if calls == 2 {
				return errors.New("the queue refused the events")
			}
			return nil
		}))
		released, err := q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.Error(t, err)
		assert.Equal(t, 3, released, "the first batch committed")
		paused, held := stillHeld(t, f)
		assert.Equal(t, 4, paused)
		assert.Equal(t, 4, held, "the next registration releases them")

		q.SetWorkflowQueuedAnnouncer(nil)
		released, err = q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v1"])
		require.NoError(t, err)
		assert.Equal(t, 4, released)
	})
}

// A change of the policy from hold to move_on releases every run the hold policy paused, those of a version that
// never comes back too: the release by version leaves them, and no registration would release them.
func TestConform_WFL250_MoveOnReleasesTheRunsHeldOnEveryVersion(t *testing.T) {
	mustClean(t, context.Background())

	t.Run("WFL-250 the release by version leaves the runs of a gone version, the release by workflow takes them", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		f.holdRuns(2, "v1")
		f.holdRuns(1, "v2")
		q := mustStore(t)
		released, err := q.ReleaseHeldWorkflowRuns(f.ctx, f.scope, f.versions["v2"])
		require.NoError(t, err)
		assert.Equal(t, 1, released, "a registration of v2 brings back only v2")

		_, err = testDB.Pool.Exec(f.ctx, `UPDATE workflows SET version_gone_policy = 'move_on' WHERE id = $1`, f.workflow)
		require.NoError(t, err)
		released, err = q.ReleaseHeldRunsOfWorkflow(f.ctx, f.scope, f.workflow)
		require.NoError(t, err)
		assert.Equal(t, 2, released, "under move_on the runs of v1 are released too")
		var paused, held, queued int
		require.NoError(t, testDB.Pool.QueryRow(f.ctx, `
			SELECT count(*) FILTER (WHERE r.state = 'paused'), count(*) FILTER (WHERE a.version_held),
				count(*) FILTER (WHERE r.state = 'queued' AND r.version_id = $2)
			FROM runs r JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
			WHERE r.definition_id = $1`, f.workflow, f.versions["v1"]).Scan(&paused, &held, &queued))
		assert.Zero(t, paused)
		assert.Zero(t, held)
		assert.Equal(t, 2, queued, "a released run keeps its pin; its next call moves it on")
	})

	t.Run("WFL-250 the release by workflow leaves a pause by a person and the runs of another project", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1", "v2")
		f.holdRuns(1, "v1")
		person := f.holdRuns(1, "v1")[0]
		_, err := testDB.Pool.Exec(f.ctx, `UPDATE run_attempts SET version_held = false WHERE run_id = $1`, person)
		require.NoError(t, err)
		other := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
		other.holdRuns(1, "v1")
		released, err := mustStore(t).ReleaseHeldRunsOfWorkflow(f.ctx, f.scope, other.workflow)
		require.NoError(t, err)
		assert.Zero(t, released, "a workflow of another project is not found in this one")
		released, err = mustStore(t).ReleaseHeldRunsOfWorkflow(f.ctx, f.scope, f.workflow)
		require.NoError(t, err)
		assert.Equal(t, 1, released)
		var state string
		require.NoError(t, testDB.Pool.QueryRow(f.ctx, `SELECT state FROM runs WHERE id = $1`, person).Scan(&state))
		assert.Equal(t, "paused", state, "a pause by a person stays")
	})

	// Recorded against specs/workflowrelease (WorkflowReleaseMoveOnConform.cfg): two runs held on v1, which no
	// registration brings back, one on v2, and one registration that sets move_on, in batches of two.
	t.Run("WFL-250 the release of a registration that sets move_on conforms to the model of the release", func(t *testing.T) {
		store.SetReleaseBatchSizeForTest(t, 2)
		f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
		ids := append(f.holdRuns(2, "v1"), f.holdRuns(1, "v2")...)
		model := map[string]string{}
		rec := newReleaseRecorder(len(ids))
		for i, id := range ids {
			model[id] = strconv.Itoa(i + 1)
			recordHeld(t, rec, i+1)
		}
		_, err := testDB.Pool.Exec(f.ctx, `UPDATE workflows SET version_gone_policy = 'move_on' WHERE id = $1`, f.workflow)
		require.NoError(t, err)
		record(t, rec, "Start", []any{1}, wftrace.SetKey("pc", "1", "loop"), wftrace.Set("policy", "move_on"),
			wftrace.SetKey("wide", "1", true), wftrace.Set("last", 1))

		q := mustStore(t)
		q.SetWorkflowQueuedAnnouncer(store.WorkflowAnnounceFunc(func(_ context.Context, _ store.DBTX, runs []*domain.JobRun) error {
			changes := make([]wftrace.Change, 0, 1+3*len(runs))
			changes = append(changes, wftrace.SetKey("pc", "1", lo.Ternary(len(runs) == 2, "loop", "done")))
			for _, run := range runs {
				n := model[run.ID]
				changes = append(changes, wftrace.SetKey("state", n, "queued"), wftrace.SetKey("held", n, false),
					wftrace.SetKey("pausedBy", n, "none"))
			}
			return rec.Record("Batch", []any{1}, changes...)
		}))
		released, err := q.ReleaseHeldRunsOfWorkflow(f.ctx, f.scope, f.workflow)
		require.NoError(t, err)
		assert.Equal(t, 3, released)
		conformRelease(t, rec, "WorkflowReleaseMoveOnConform.cfg")
	})
}

// Every registration looks for the held runs of each workflow it names, an unchanged registration too. The look
// must find the paused runs of the workflow through idx_runs_live, not walk the history of the workflow through
// idx_runs_definition_created.
func TestWorkflowHeldRunsReadNoHistory_WFL240(t *testing.T) {
	mustClean(t, context.Background())
	f := newVersionFixture(t, domain.VersionGoneHold, "v1", "v2")
	_, err := testDB.Pool.Exec(f.ctx, `
		INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, attempt, max_attempts,
			created_at, finished_at)
		SELECT uuidv7(), $1, 'workflow', 'completed', 'worker', $2, $3, 1, 3,
			now() - n * interval '1 second', now() - n * interval '1 second'
		FROM generate_series(1, 20000) n`, f.project, f.workflow, f.versions["v1"])
	require.NoError(t, err)
	f.holdRuns(3, "v1")
	_, err = testDB.Pool.Exec(f.ctx, `VACUUM (ANALYZE) runs, run_attempts, workflow_versions`)
	require.NoError(t, err)

	rows, err := testDB.Pool.Query(f.ctx, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "+store.WorkflowHeldRunsSQLForTest,
		f.project, f.versions["v1"], 500)
	require.NoError(t, err)
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	plan := strings.Join(lines, "\n")
	t.Log(plan)
	assert.Contains(t, plan, "idx_runs_live", plan)
	assert.NotContains(t, plan, "idx_runs_definition_created", plan)
	assert.NotContains(t, plan, "Seq Scan on runs", plan)
}

// A call reads the version-gone policy with its run when it starts. A registration that changes the policy while
// the call is out must not leave the end of the call deciding with the old copy: under move_on a hold would last
// until a person, since the release of that registration found nothing held.
func TestConform_WFL253_AVersionGoneEndReadsThePolicyAgain(t *testing.T) {
	mustClean(t, context.Background())

	callRun := func(t *testing.T, m *modelRun) *store.WorkflowCallRun {
		t.Helper()
		run, err := mustStore(t).GetWorkflowCallRun(m.f.ctx, m.id)
		require.NoError(t, err)
		return run
	}
	setPolicy := func(t *testing.T, f *versionFixture, policy domain.VersionGonePolicy) {
		t.Helper()
		_, err := testDB.Pool.Exec(f.ctx, `UPDATE workflows SET version_gone_policy = $2 WHERE id = $1`, f.workflow, string(policy))
		require.NoError(t, err)
	}

	// Recorded against specs/workflowrelease (WorkflowReleaseLateGoneConform.cfg): one run on a version that never
	// comes back, whose call read hold, and one registration that sets move_on while the call is out.
	t.Run("WFL-253 a call that read hold and ends after a change to move_on does not hold its run", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneHold, "v1")
		m := f.start("v1")
		rec := newReleaseRecorder(1)
		run := callRun(t, m)
		require.Equal(t, domain.VersionGoneHold, run.VersionGone)
		record(t, rec, "CallStart", []any{1}, wftrace.SetKey("calling", "1", true), wftrace.SetKey("seen", "1", "hold"))

		setPolicy(t, f, domain.VersionGoneMoveOn)
		record(t, rec, "Start", []any{1}, wftrace.SetKey("pc", "1", "loop"), wftrace.Set("policy", "move_on"),
			wftrace.SetKey("wide", "1", true), wftrace.Set("last", 1))
		released, err := mustStore(t).ReleaseHeldRunsOfWorkflow(f.ctx, f.scope, f.workflow)
		require.NoError(t, err)
		require.Zero(t, released, "the call is out, so no run is held yet")
		record(t, rec, "Batch", []any{1}, wftrace.SetKey("pc", "1", "done"))

		move := m.endCallOf(run, versionGoneEnd("v9"))
		assert.Equal(t, domain.RunStateQueued, move.To)
		row := m.read()
		assert.Equal(t, "queued", row.state, "the run moves on at its next call")
		assert.False(t, row.versionHeld)
		assert.Zero(t, row.alerts, "a run that is not held writes no alert")
		record(t, rec, "Gone", []any{1}, wftrace.SetKey("calling", "1", false),
			wftrace.SetKey("state", "1", lo.Ternary(row.state == "paused", "paused", "queued")),
			wftrace.SetKey("held", "1", row.versionHeld),
			wftrace.SetKey("pausedBy", "1", lo.Ternary(row.versionHeld, "hold", "none")))
		conformRelease(t, rec, "WorkflowReleaseLateGoneConform.cfg")
	})

	t.Run("WFL-253 a call that read move_on and ends after a change back to hold holds its run", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
		m := f.start("v1")
		run := callRun(t, m)
		require.Equal(t, domain.VersionGoneMoveOn, run.VersionGone)
		setPolicy(t, f, domain.VersionGoneHold)

		move := m.endCallOf(run, versionGoneEnd("v9"))
		assert.Equal(t, domain.RunStatePaused, move.To)
		row := m.read()
		assert.Equal(t, "paused", row.state)
		assert.True(t, row.versionHeld, "the hold the workflow has now applies")
		assert.Equal(t, 1, row.alerts)
	})

	t.Run("WFL-253 an end waits for a registration that is changing the policy and decides with its policy", func(t *testing.T) {
		f := newVersionFixture(t, domain.VersionGoneHold, "v1")
		m := f.start("v1")
		run := callRun(t, m)

		// The registration holds the workflow row, as registerWorkflowsTx does until it commits.
		tx, err := testDB.Pool.Begin(f.ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(f.ctx)) })
		_, err = tx.Exec(f.ctx, `SELECT 1 FROM workflows WHERE id = $1 FOR NO KEY UPDATE`, f.workflow)
		require.NoError(t, err)
		_, err = tx.Exec(f.ctx, `UPDATE workflows SET version_gone_policy = 'move_on' WHERE id = $1`, f.workflow)
		require.NoError(t, err)

		type ended struct {
			move store.WorkflowCallMove
			err  error
		}
		done := make(chan ended, 1)
		go func() {
			move, err := m.endCallOfErr(run, versionGoneEnd("v9"))
			done <- ended{move: move, err: err}
		}()
		select {
		case e := <-done:
			t.Fatalf("the end did not wait for the registration: %+v", e)
		case <-time.After(300 * time.Millisecond):
		}
		require.NoError(t, tx.Commit(f.ctx))
		e := <-done
		require.NoError(t, e.err)
		assert.Equal(t, domain.RunStateQueued, e.move.To, "the end reads the policy the registration committed")
		assert.False(t, m.read().versionHeld)
	})
}
