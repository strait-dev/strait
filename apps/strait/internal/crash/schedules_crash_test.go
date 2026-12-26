//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
)

// TestScheduleLeaderKilledMidBatch kills the schedule leader inside a fire
// transaction, after it moved the schedules and again after it wrote the runs,
// while a second worker stands by. The standby must find the time still due and
// fire it once, for every schedule of every job, and fire nothing for a schedule
// whose delete was answered before the time.
func TestScheduleLeaderKilledMidBatch(t *testing.T) {
	const jobs = 3
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	leader, standby := s.Process("engine-1"), s.Process("engine-2")

	scope, err := store.NewProjectScope(s.ProjectID())
	require.NoError(t, err)
	st := store.New(s.DB)
	scheduleIDs, deletedIDs := make([]string, 0, 2*jobs), make([]string, 0, jobs)
	addSchedule := func(jobID, name string) string {
		schedule := &domain.Schedule{TargetKind: domain.ScheduleTargetJob, TargetID: jobID, Name: name, Cron: "* * * * *"}
		require.NoError(t, st.CreateSchedule(ctx, scope, schedule))
		return schedule.ID
	}
	for i := range jobs {
		jobID, err := s.CreateJob(ctx, JobSpec{Name: fmt.Sprintf("cron-leader-%d", i)})
		require.NoError(t, err)
		scheduleIDs = append(scheduleIDs, addSchedule(jobID, "first"), addSchedule(jobID, "second"))
		deletedIDs = append(deletedIDs, addSchedule(jobID, "deleted"))
	}

	leaders := func(t *testing.T) int {
		t.Helper()
		var n int
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT count(*)::int FROM pg_locks
			WHERE locktype = 'advisory' AND granted AND classid = 0 AND objid = $1::oid
			  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
			singletonLock("cron_leader")).Scan(&n))
		return n
	}

	// killedAt arms the leader, lets the next fire time kill it at point, and
	// checks what the standby made of that time.
	killedAt := func(t *testing.T, point crashpoint.Point) {
		t.Helper()
		require.NoError(t, standby.Kill())
		// Leave room to hand the lock over before the fire time.
		if now := time.Now(); now.Second() > 35 {
			time.Sleep(time.Until(now.Truncate(time.Minute).Add(time.Minute + 5*time.Second)))
		}
		leader.SetEnv(crashpoint.EnvVar, string(point))
		require.NoError(t, leader.Restart(ctx))
		leader.UnsetEnv(crashpoint.EnvVar)
		require.Eventually(t, func() bool { return leaders(t) == 1 }, 20*time.Second, 100*time.Millisecond)
		require.NoError(t, standby.Start(ctx))
		deleted := deletedIDs[0]
		deletedIDs = deletedIDs[1:]
		require.NoError(t, st.DeleteSchedule(ctx, scope, deleted))

		due := time.Now().Truncate(time.Minute).Add(time.Minute)
		wctx, wcancel := context.WithDeadline(ctx, due.Add(30*time.Second))
		defer wcancel()
		require.NoError(t, waitExit(wctx, leader), "the leader did not die at %s", point)
		assert.Equal(t, 1, leader.CrashpointHits()[point])

		slot := due.UTC().Format(time.RFC3339)
		for _, scheduleID := range scheduleIDs {
			key := "schedule:" + scheduleID + ":" + slot
			made := func() (runs, claims int, lag float64) {
				require.NoError(t, s.DB.QueryRow(ctx, `
					SELECT (SELECT count(*)::int FROM runs WHERE project_id = $1 AND idempotency_key = $2),
					       (SELECT count(*)::int FROM idempotency_keys WHERE project_id = $1 AND key = $2),
					       COALESCE((SELECT EXTRACT(EPOCH FROM min(created_at) - $3::timestamptz)::float8
					                 FROM runs WHERE project_id = $1 AND idempotency_key = $2), -1)`,
					s.ProjectID(), key, due).Scan(&runs, &claims, &lag))
				return runs, claims, lag
			}
			require.Eventually(t, func() bool { runs, _, _ := made(); return runs > 0 },
				45*time.Second, 200*time.Millisecond, "the standby did not fire %s", key)
			runs, claims, lag := made()
			assert.Equal(t, 1, runs, key)
			assert.Equal(t, 1, claims, key)
			assert.Less(t, lag, 45.0, "TRIG-034 takes over within the failover bound")
			t.Logf("%s: %s fired %.2fs after its time", point, key, lag)
		}
		var late int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*)::int FROM runs WHERE project_id = $1 AND idempotency_key = $2`,
			s.ProjectID(), "schedule:"+deleted+":"+slot).Scan(&late))
		assert.Zero(t, late, "TRIG-012 a deleted schedule fires nothing more")
		require.NoError(t, leader.Start(ctx))
	}

	t.Run("TRIG-034 TRIG-012 the leader dies between moving the schedules and admitting the runs", func(t *testing.T) {
		killedAt(t, crashpoint.SchedulerAfterScheduleAdvance)
	})
	t.Run("TRIG-034 TRIG-012 the leader dies mid-batch with the runs written and not committed", func(t *testing.T) {
		killedAt(t, crashpoint.SchedulerBeforeFireCommit)
	})
}
