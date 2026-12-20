//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	"strait/internal/workflowclient"
)

// atRunOf holds the transaction that creates a run of a definition. At its commit, the run is there although the process
// that asked for it is already dead; at its statement, a kill takes the run with it.
func atRunOf(definitionID string, atCommit bool) RelayPoint {
	return RelayPoint{
		table: "runs", timing: "AFTER INSERT", level: triggerRowLevel,
		when: fmt.Sprintf("WHEN (NEW.definition_id = '%s')", uuid.MustParse(definitionID)), atCommit: atCommit,
	}
}

// createdEntry is an entry of the Record that says that a run was created.
type createdEntry struct{ Action, SubjectType, SubjectID, ActorType, ActorID string }

// createdEntries waits until the relay published everything and reads the entries about the creation of a run: those of
// the relay, and those a route wrote of its own.
func (s *Stack) createdEntries(ctx context.Context, t *testing.T, runID string) []createdEntry {
	t.Helper()
	require.Eventually(t, func() bool {
		var pending int
		err := s.DB.QueryRow(ctx, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND published_at IS NULL AND topic <> 'record.appended'`,
			s.ProjectID()).Scan(&pending)
		return err == nil && pending == 0
	}, RelayFailoverBound, 200*time.Millisecond, "the relay did not publish every event")
	rows, err := s.DB.Query(ctx, `
		SELECT action, subject_type, subject_id, actor_type, actor_id FROM record_entries
		WHERE project_id = $1 AND data->>'run_id' = $2 AND (data->>'change' = 'created' OR action LIKE '%.triggered')
		ORDER BY seq`, s.ProjectID(), runID)
	require.NoError(t, err)
	entries, err := pgx.CollectRows(rows, pgx.RowToStructByPos[createdEntry])
	require.NoError(t, err)
	return entries
}

// runsOf reads the ids of the runs of a definition.
func (s *Stack) runsOf(ctx context.Context, t *testing.T, definitionID string) []string {
	t.Helper()
	rows, err := s.DB.Query(ctx, `SELECT id::text FROM runs WHERE project_id = $1 AND definition_id = $2 ORDER BY id`, s.ProjectID(), definitionID)
	require.NoError(t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return ids
}

func noSteps(*workflowclient.Context, jsontext.Value) (any, error) { return map[string]any{}, nil }

// TestTriggerKilledAtItsCommitKeepsItsEntry kills the API while the transaction of a trigger commits, so nothing that the
// process would have done after the commit can happen. The run is there, and its entry in the Record has to name the
// person who asked, once.
func TestTriggerKilledAtItsCommitKeepsItsEntry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()

	s := Start(t, Config{})
	app, err := s.StartWorkflowApp(ctx, "v1", WorkflowSpec{Slug: "recorded", Code: noSteps})
	require.NoError(t, err)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "recorded"})
	require.NoError(t, err)
	pipeline, err := s.CreatePipeline(ctx, PipelineSpec{Name: "recorded"})
	require.NoError(t, err)

	const person = "person-7"
	for _, target := range []struct{ kind, id, path, action string }{
		{"job", jobID, "/v2/jobs/", domain.AuditActionJobTriggered},
		{"pipeline", pipeline.ID, "/v2/pipelines/", domain.AuditActionPipelineTriggered},
		{"workflow", app.WorkflowID("recorded"), "/v2/workflows/", domain.AuditActionWorkflowTriggered},
	} {
		t.Run("REC-001 a "+target.kind+" trigger killed at its commit leaves one entry with who asked", func(t *testing.T) {
			api := s.Process("api")
			gate, err := s.HoldRelayAt(ctx, atRunOf(target.id, true))
			require.NoError(t, err)
			asking := tasks.New(t)
			var lost error
			asking.Go(func() {
				_, lost = s.postAs(ctx, target.path+target.id+"/trigger", "recorded-"+target.kind, person,
					map[string]any{bodyPayload: map[string]any{bodyKey: "recorded"}}, nil)
			})
			backend, err := gate.WaitHeld(ctx)
			require.NoError(t, err)
			require.NoError(t, api.Kill())
			asking.Wait()
			require.Error(t, lost, "the killed API answered")
			require.NoError(t, gate.Remove(ctx))
			require.NoError(t, s.WaitBackendGone(ctx, backend))
			runs := s.runsOf(ctx, t, target.id)
			require.NoError(t, api.Start(ctx))

			require.Len(t, runs, 1, "the trigger committed")
			want := []createdEntry{{Action: target.action, SubjectType: target.kind, SubjectID: target.id, ActorType: "user", ActorID: person}}
			assert.Equal(t, want, s.createdEntries(ctx, t, runs[0]))
		})
	}
}

// TestWorkflowScheduleLeaderKilledMidBatch kills the schedule leader while it starts the runs of one batch, with a job and
// three workflows due at the same time, and lets a standby finish the batch. Each schedule gets one run, and each run
// one entry in the Record, which names the system and nobody else. The schedules have one time an hour: a time that
// a later one overtakes is decided without a run, and the claim of a dead leader lasts two minutes.
func TestWorkflowScheduleLeaderKilledMidBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(14*time.Minute))
	defer cancel()

	s := Start(t, Config{})
	leader, standby := s.Process("engine-1"), s.Process("engine-2")
	slugs := []string{"first", "second", "third"}
	specs := make([]WorkflowSpec, len(slugs))
	for i, slug := range slugs {
		specs[i] = WorkflowSpec{Slug: slug, Code: noSteps}
	}
	app, err := s.StartWorkflowApp(ctx, "v1", specs...)
	require.NoError(t, err)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "scheduled"})
	require.NoError(t, err)
	targets := map[string]domain.ScheduleTargetKind{jobID: domain.ScheduleTargetJob}
	for _, slug := range slugs {
		targets[app.WorkflowID(slug)] = domain.ScheduleTargetWorkflow
	}
	scope, err := store.NewProjectScope(s.ProjectID())
	require.NoError(t, err)
	st := store.New(s.DB)

	for _, death := range []struct {
		when     string
		atCommit bool
	}{{"before the run commits", false}, {"as the run commits", true}} {
		t.Run("TRIG-034 REC-001 the leader dies "+death.when, func(t *testing.T) {
			// Both stop, so the one holder of the lock is the leader and not the session of a killed process.
			require.NoError(t, standby.Kill())
			if leader.Running() {
				require.NoError(t, leader.Kill())
			}
			require.Eventually(t, func() bool { return s.scheduleLeaders(ctx, t) == 0 }, RelayFailoverBound, 100*time.Millisecond)
			require.NoError(t, leader.Start(ctx))
			require.Eventually(t, func() bool { return s.scheduleLeaders(ctx, t) == 1 }, RelayFailoverBound, 100*time.Millisecond)
			require.NoError(t, standby.Start(ctx))
			gate, err := s.HoldRelayAt(ctx, atRunOf(app.WorkflowID("second"), death.atCommit))
			require.NoError(t, err)

			// Far enough for the schedules to be there before their time.
			due := time.Now().UTC().Add(10 * time.Second).Truncate(time.Minute).Add(time.Minute)
			keys := make(map[string]string, len(targets))
			for id, kind := range targets {
				schedule := &domain.Schedule{TargetKind: kind, TargetID: id, Name: death.when, Cron: fmt.Sprintf("%d * * * *", due.Minute()), Timezone: "UTC"}
				require.NoError(t, st.CreateSchedule(ctx, scope, schedule))
				keys[schedule.ID] = "schedule:" + schedule.ID + ":" + due.Format(time.RFC3339)
			}
			require.NoError(t, sleepCtx(ctx, time.Until(due)))
			backend, err := gate.WaitHeld(ctx)
			require.NoError(t, err, "no run of a workflow schedule was created: has the scheduler a WorkflowTrigger?")
			require.NoError(t, leader.Kill())
			require.NoError(t, gate.Remove(ctx))
			require.NoError(t, s.WaitBackendGone(ctx, backend))

			for scheduleID, key := range keys {
				runOf := func() []string {
					rows, err := s.DB.Query(ctx, `SELECT id::text FROM runs WHERE project_id = $1 AND schedule_id = $2 AND idempotency_key = $3`,
						s.ProjectID(), scheduleID, key)
					require.NoError(t, err)
					ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
					require.NoError(t, err)
					return ids
				}
				require.Eventually(t, func() bool { return len(runOf()) > 0 }, 4*time.Minute, 500*time.Millisecond, "the standby did not fire %s", key)
			}
			// The standby is done when no schedule of the batch is due or put off any more.
			require.Eventually(t, func() bool {
				var waiting int
				err := s.DB.QueryRow(ctx, `SELECT count(*) FROM schedules WHERE project_id = $1 AND (next_fire_at <= now() OR pending_since IS NOT NULL)`,
					s.ProjectID()).Scan(&waiting)
				return err == nil && waiting == 0
			}, 4*time.Minute, 500*time.Millisecond, "the batch is not decided")

			for scheduleID := range keys {
				rows, err := s.DB.Query(ctx, `SELECT id::text FROM runs WHERE project_id = $1 AND schedule_id = $2`, s.ProjectID(), scheduleID)
				require.NoError(t, err)
				runs, err := pgx.CollectRows(rows, pgx.RowTo[string])
				require.NoError(t, err)
				require.Len(t, runs, 1, "a time of a schedule is one run")
				entries := s.createdEntries(ctx, t, runs[0])
				require.Len(t, entries, 1)
				assert.Equal(t, createdEntry{Action: "run.created", SubjectType: "run", SubjectID: runs[0], ActorType: "system", ActorID: "system:events"}, entries[0])
				require.NoError(t, st.DeleteSchedule(ctx, scope, scheduleID))
			}
		})
	}
}

// scheduleLeaders counts the sessions that hold the lock of the schedule leader.
func (s *Stack) scheduleLeaders(ctx context.Context, t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT count(*)::int FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND classid = 0 AND objid = $1::oid
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
		singletonLock("cron_leader")).Scan(&n))
	return n
}
