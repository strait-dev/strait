//go:build integration

package workflows_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// Rows WFL-153 and WFL-155 of coverage/workflows.md: which cleanups a run has, and what a replay of a dead letter
// takes of them.

func (s *selectDB) saveDefer(t *testing.T, run string, claim int64, name string) {
	t.Helper()
	answers, err := s.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{{
		RunID: run, ProjectID: s.project, Attempt: 1, Claim: claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowStepWrite{{
			Key: domain.StepKey("", name, 0), Name: name, Type: string(domain.StepTypeDefer), State: "completed", Attempt: 1,
		}},
	}})
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answers[0].Verdict)
}

func (s *selectDB) cleanupRunOf(t *testing.T, parent string) (string, bool) {
	t.Helper()
	var id string
	rows, err := s.pool.Query(t.Context(), `SELECT cleanup_run_id::text FROM workflow_cleanups WHERE parent_run_id = $1`, parent)
	require.NoError(t, err)
	defer rows.Close()
	found := rows.Next()
	if found {
		require.NoError(t, rows.Scan(&id))
	}
	require.False(t, rows.Next(), "a parent has one cleanup run")
	require.NoError(t, rows.Err())
	return id, found
}

func (s *selectDB) countOf(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, s.pool.QueryRow(t.Context(), query, args...).Scan(&n))
	return n
}

// WFL-153: a run whose code reached one step.defer and went another way before a second line registers one
// cleanup only. The line the code never reached has no row, so the cleanup run is for the one that has.
func TestDefer_WFL153_ALineTheRunNeverReachedHasNoCleanup(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf153")
	run := s.registered(t, "")
	claim := s.claim(t, run)
	s.saveDefer(t, run, claim, "release-seat") // the line "release-card" after the branch is never reached
	s.endCall(t, run, claim, store.WorkflowCallMove{To: domain.RunStateCompleted})

	cleanup, ok := s.cleanupRunOf(t, run)
	require.True(t, ok, "the one registered cleanup has a cleanup run")
	assert.Equal(t, 1, s.countOf(t, `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1 AND kind = 'defer'`, run),
		"one defer row: nothing is registered for the line that was not reached")
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	page, err := s.q.ReadWorkflowJournal(t.Context(), scope, run, uuid.Nil, 1<<20)
	require.NoError(t, err)
	var defers []string
	for i := range page.Rows {
		if page.Rows[i].Type == string(domain.StepTypeDefer) {
			defers = append(defers, page.Rows[i].Name)
		}
	}
	assert.Equal(t, []string{"release-seat"}, defers, "the cleanup call carries this one cleanup and no other")
	assert.NotEmpty(t, cleanup)
}

// WFL-155: a replay of a dead letter whose cleanups already ran is a new run with no journal, no defer row and no
// cleanup run: the old cleanups are not run again, and the old cleanup run is not touched.
func TestDefer_WFL155_AReplayOfADeadLetterWhoseCleanupsRanStartsWithNoCleanupHistory(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf155")
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	run := s.registered(t, "")
	claim := s.claim(t, run)
	s.saveDefer(t, run, claim, "release")
	s.saveDefer(t, run, claim, "refund")
	s.endCall(t, run, claim, store.WorkflowCallMove{
		To: domain.RunStateDeadLetter, Reason: domain.FailureReasonNonRetryable, Error: "card declined",
	})
	cleanup, ok := s.cleanupRunOf(t, run)
	require.True(t, ok, "a dead letter gets its cleanups")

	// The cleanup run runs both cleanups and completes.
	_, err = s.pool.Exec(t.Context(), `UPDATE runs SET state = 'queued' WHERE id = $1 AND state = 'scheduled'`, cleanup)
	require.NoError(t, err)
	cleanupClaim := s.claim(t, cleanup)
	for _, name := range []string{"refund", "release"} {
		answers, err := s.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{{
			RunID: cleanup, ProjectID: s.project, Attempt: 1, Claim: cleanupClaim, Met: -1, MaxSteps: 1000,
			Steps: []store.WorkflowStepWrite{{
				Key: domain.StepKey("", name, 0), Name: name, Type: string(domain.StepTypeCleanup), State: "completed", Attempt: 1,
			}},
		}})
		require.NoError(t, err)
		require.Equal(t, store.WorkflowSaved, answers[0].Verdict)
	}
	s.endCall(t, cleanup, cleanupClaim, store.WorkflowCallMove{To: domain.RunStateCompleted})
	cleanupSteps := s.countOf(t, `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, cleanup)
	require.Equal(t, 2, cleanupSteps)

	var created string
	replay, err := s.q.ReplayWorkflowDeadLetter(t.Context(), scope, run, nil,
		func(ctx context.Context, tx store.DBTX, source store.WorkflowReplaySource) (string, error) {
			created = uuid.Must(uuid.NewV7()).String()
			_, err := tx.Exec(ctx, `
				INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, payload, priority, tags,
					replay_of_run_id, triggered_by)
				VALUES ($1, $2, 'workflow', 'queued', 'worker', $3, $4, $5, $6, $7, $8, 'replay')`,
				created, source.ProjectID, source.WorkflowID, source.VersionID, []byte(source.Payload), source.Priority,
				[]byte(source.Tags), source.RunID)
			return created, err
		})
	require.NoError(t, err)
	require.True(t, replay.Created)
	require.Equal(t, created, replay.RunID)

	assert.Zero(t, s.countOf(t, `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, created), "no journal row is copied")
	assert.Zero(t, s.countOf(t,
		`SELECT count(*) FROM workflow_cleanups WHERE parent_run_id = $1 OR cleanup_run_id = $1`, created),
		"the new run has no cleanup run and is no cleanup run")
	// The old cleanup run is where it was: the same link, the same two cleanup rows, completed.
	again, ok := s.cleanupRunOf(t, run)
	require.True(t, ok)
	assert.Equal(t, cleanup, again)
	assert.Equal(t, cleanupSteps, s.countOf(t, `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, cleanup))
	assert.Equal(t, domain.RunStateCompleted, s.state(t, cleanup))
	assert.Equal(t, domain.RunStateDeadLetter, s.state(t, run), "the old run stays a dead letter")
	assert.Equal(t, domain.RunStateQueued, s.state(t, created))
}

// WFL-238: a cleanup call reads the journal of its parent through its own cleanup run, page after page by the
// cursor: only the token of a cleanup call reads it, the parent is found from the run of the token, and a run that
// carries out no cleanups has no parent to read.
func TestDefer_WFL238_ACleanupCallReadsTheJournalOfItsParentByTheCursor(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf238")
	run := s.registered(t, "")
	claim := s.claim(t, run)
	for _, name := range []string{"release", "refund"} {
		s.saveDefer(t, run, claim, name)
	}
	s.saveStep(t, run, claim, "charge")
	s.endCall(t, run, claim, store.WorkflowCallMove{To: domain.RunStateCompleted})
	cleanup, ok := s.cleanupRunOf(t, run)
	require.True(t, ok)

	saver := workflows.NewSaver(s.q)
	caller := workflows.Caller{RunID: cleanup, ProjectID: s.project, Attempt: 1, Claim: 1, Cleanup: true}

	first, err := saver.ReadParentSteps(t.Context(), caller, "")
	require.NoError(t, err)
	require.Len(t, first.Steps, 3, "the journal of the parent, not that of the cleanup run")
	names := make([]string, len(first.Steps))
	for i := range first.Steps {
		names[i] = first.Steps[i].Name
	}
	assert.ElementsMatch(t, []string{"release", "refund", "charge"}, names)

	rest, err := saver.ReadParentSteps(t.Context(), caller, workflows.KeyText(domain.StepKey("", first.Steps[0].Name, 0)))
	require.NoError(t, err)
	assert.Len(t, rest.Steps, 2, "the page after the first key holds the two rows after it")
	for i := range rest.Steps {
		assert.NotEqual(t, first.Steps[0].Name, rest.Steps[i].Name, "the cursor moves forward")
	}

	_, err = saver.ReadParentSteps(t.Context(), caller, "not-a-key")
	var refusal *workflows.ProtocolError
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, workflows.CodeBadRequest, refusal.Code, "a cursor that is no key is refused")

	notCleanup := caller
	notCleanup.Cleanup = false
	_, err = saver.ReadParentSteps(t.Context(), notCleanup, "")
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, workflows.CodeForbidden, refusal.Code, "another token is refused")

	plain := workflows.Caller{RunID: run, ProjectID: s.project, Attempt: 1, Claim: 1, Cleanup: true}
	_, err = saver.ReadParentSteps(t.Context(), plain, "")
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, workflows.CodeNotFound, refusal.Code, "a run that is no cleanup run has no parent")
}

// OBS-010: the cleanup run that the database creates when a run ends stays in the trace of that run, and so do the
// events of both.
func TestOBS010_TheCleanupRunStaysInTheTraceOfItsParent(t *testing.T) {
	s := newSelectDB(t, "workflows-obs010-cleanup")
	const trace, traceparent = "4bf92f3577b34da6a3ce929d0e0e4736", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	run := s.registered(t, "")
	_, err := s.pool.Exec(t.Context(), `UPDATE runs SET metadata = $2 WHERE id = $1`, run,
		`{"_trace_parent":"`+traceparent+`","_trace_state":"a=1","other":"x"}`)
	require.NoError(t, err)
	claim := s.claim(t, run)
	s.saveDefer(t, run, claim, "release")
	s.endCall(t, run, claim, store.WorkflowCallMove{
		To: domain.RunStateDeadLetter, Reason: domain.FailureReasonNonRetryable, Error: "card declined",
	})
	cleanup, ok := s.cleanupRunOf(t, run)
	require.True(t, ok)

	var metadata map[string]string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT metadata FROM runs WHERE id = $1`, cleanup).Scan(&metadata))
	assert.Equal(t, map[string]string{domain.RunMetadataTraceParent: traceparent, domain.RunMetadataTraceState: "a=1"}, metadata)
	assert.Equal(t, trace, domain.RunTraceID(metadata))

	untraced := s.registered(t, "")
	claim = s.claim(t, untraced)
	s.saveDefer(t, untraced, claim, "release")
	s.endCall(t, untraced, claim, store.WorkflowCallMove{To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: "x"})
	cleanup, ok = s.cleanupRunOf(t, untraced)
	require.True(t, ok)
	metadata = nil
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT metadata FROM runs WHERE id = $1`, cleanup).Scan(&metadata))
	assert.Empty(t, metadata, "a parent with no trace gives none")
}

// WFL-149: the deadline of a cleanup run ends it with a cleanup undone, so the timer that does it writes the event
// and the Record entry too, for the cleanup run and for no other run of the same batch.
func TestDefer_WFL149_TheDeadlineOfACleanupRunTellsThatItFailed(t *testing.T) {
	s := newSelectDB(t, "workflows-wfl149-deadline")
	parent := s.registered(t, "")
	claim := s.claim(t, parent)
	s.saveDefer(t, parent, claim, "refund")
	s.endCall(t, parent, claim, store.WorkflowCallMove{To: domain.RunStateCompleted})
	cleanup, ok := s.cleanupRunOf(t, parent)
	require.True(t, ok)
	_, err := s.pool.Exec(t.Context(), `UPDATE runs SET state = 'queued' WHERE id = $1 AND state = 'scheduled'`, cleanup)
	require.NoError(t, err)
	s.claim(t, cleanup)
	_, err = s.pool.Exec(t.Context(),
		`UPDATE timers SET fire_at = now() - interval '1 second' WHERE kind = 'run_deadline' AND subject_id = $1`, cleanup)
	require.NoError(t, err)

	ordinary := s.registered(t, "")
	s.claim(t, ordinary)
	s.fireDeadline(t, ordinary)

	for run, want := range map[string]int{cleanup: 1, ordinary: 0} {
		assert.Equal(t, domain.RunStateTimedOut, s.state(t, run))
		assert.Equal(t, want, s.countOf(t, `SELECT count(*) FROM event_outbox
			WHERE topic = 'cleanup.failed' AND aggregate_id = $1::text AND payload->>'state' = 'timed_out'`, run))
		assert.Equal(t, want, s.countOf(t, `SELECT count(*) FROM record_entries
			WHERE action = 'cleanup.failed' AND run_id = $1::uuid AND project_id = $2::uuid`, run, s.project))
	}
	assert.Equal(t, domain.RunStateCompleted, s.state(t, parent), "the parent keeps its end")
}
