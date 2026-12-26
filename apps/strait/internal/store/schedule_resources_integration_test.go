//go:build integration

package store_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

func isolationSchedule(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	row := environmentSchedule(t, ctx, q, owner.ProjectID(), "")
	return isolationRow{
		get: func(ctx context.Context, other store.ProjectScope) (bool, error) { return row.get(ctx, other) },
		list: func(ctx context.Context, other store.ProjectScope) (bool, error) {
			return row.lists[0](ctx, other)
		},
		update: func(ctx context.Context, other store.ProjectScope) error {
			return errors.Join(row.writes["create"](ctx, other), row.writes["update"](ctx, other),
				row.writes["pause"](ctx, other), row.writes["resume"](ctx, other))
		},
		remove: func(ctx context.Context, other store.ProjectScope) error { return row.writes["delete"](ctx, other) },
		where:  row.where, args: row.args,
	}
}

// scheduleTargets makes a job, a pipeline and a workflow of one project, none with a schedule.
func scheduleTargets(t *testing.T, ctx context.Context, q *store.Queries, scope store.ProjectScope) map[domain.ScheduleTargetKind]string {
	t.Helper()
	job := baseJob(newID(), scope.ProjectID())
	job.Cron, job.PayloadSchema = "", nil
	require.NoError(t, q.CreateJob(ctx, job))
	pipeline := &domain.Pipeline{ID: newID(), ProjectID: scope.ProjectID(), Name: "p", Slug: "p-" + newID(), Enabled: true, Version: 1}
	require.NoError(t, q.CreatePipeline(ctx, pipeline))
	return map[domain.ScheduleTargetKind]string{
		domain.ScheduleTargetJob: job.ID, domain.ScheduleTargetPipeline: pipeline.ID,
		domain.ScheduleTargetWorkflow: scheduledWorkflow(t, ctx, q, scope, nil),
	}
}

func scheduledWorkflow(t *testing.T, ctx context.Context, q *store.Queries, scope store.ProjectScope, inputSchema json.RawMessage) string {
	t.Helper()
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	url := "https://example.com/" + newID()
	reg, err := q.RegisterWorkflows(ctx, scope, &store.WorkflowRegistration{
		CodeVersion: "v1", Protocol: domain.WorkflowProtocolVersion, URL: url,
		SigningSecret: crypto.NewSecretString("a-signing-secret-of-at-least-32-bytes-" + newID()),
		Workflows: []store.RegisteredDefinition{{
			Slug: "w-" + newID(), Hash: sha256.Sum256([]byte(url)),
			Definition: domain.WorkflowDefinition{Name: "w", MaxAttempts: 3, InputSchema: inputSchema},
		}},
	})
	require.NoError(t, err)
	return reg.Workflows[0].WorkflowID
}

func TestScheduleOfEachTarget_TRIG010(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	scope := scopedProject(newID())
	targets := scheduleTargets(t, ctx, q, scope)

	for kind, targetID := range targets {
		t.Run("TRIG-010 "+string(kind), func(t *testing.T) {
			schedule := &domain.Schedule{
				TargetKind: kind, TargetID: targetID, Name: "nightly", Cron: "0 3 * * *", Timezone: "Europe/Lisbon",
				Payload: json.RawMessage(`{"full": true}`), CreatedBy: "user-1",
			}
			require.NoError(t, q.CreateSchedule(ctx, scope, schedule))
			require.NotEmpty(t, schedule.ID)
			assert.Equal(t, domain.OverlapPolicyAllow, schedule.OverlapPolicy)
			assert.False(t, schedule.IsDefault())

			err := q.CreateSchedule(ctx, scope, &domain.Schedule{TargetKind: kind, TargetID: targetID, Name: "nightly", Cron: "@daily"})
			require.ErrorIs(t, err, store.ErrScheduleNameTaken)

			read, err := q.GetSchedule(ctx, scope, schedule.ID)
			require.NoError(t, err)
			assert.Equal(t, schedule, read)
			assert.JSONEq(t, `{"full": true}`, string(read.Payload))

			armed, ok := dueSchedule(t, ctx, q, targetID)
			require.True(t, ok, "a new schedule is due at once, to learn its next time")
			assert.Equal(t, schedule.ID, armed.Key.ID)
			reads, err := domain.CronSchedule(schedule.Cron, schedule.Timezone)
			require.NoError(t, err)
			require.NotNil(t, schedule.NextFireAt)
			assert.True(t, schedule.NextFireAt.Equal(reads.Next(armed.NextFireAt)), "the answer has the next time of the expression")
			later := reads.Next(*schedule.NextFireAt).UTC()
			require.NoError(t, q.MoveSchedules(ctx, []store.ScheduleMove{{Key: armed.Key, Seen: armed.NextFireAt, Next: later}}))

			renamed, err := q.UpdateSchedule(ctx, scope, schedule.ID, domain.ScheduleChange{
				Name: new("weekly"), OverlapPolicy: new(domain.OverlapPolicySkip), Payload: new(json.RawMessage(nil)),
			})
			require.NoError(t, err)
			assert.Equal(t, "weekly", renamed.Name)
			assert.Equal(t, domain.OverlapPolicySkip, renamed.OverlapPolicy)
			assert.Nil(t, renamed.Payload)
			require.NotNil(t, renamed.NextFireAt)
			assert.True(t, renamed.NextFireAt.Equal(later), "a change that is not the times leaves the next one")

			moved, err := q.UpdateSchedule(ctx, scope, schedule.ID, domain.ScheduleChange{Timezone: new("")})
			require.NoError(t, err)
			require.NotNil(t, moved.NextFireAt)
			assert.Equal(t, 3, moved.NextFireAt.Hour(), "a new time zone gives a new next time")
			assert.Zero(t, moved.NextFireAt.Minute())

			paused, err := q.PauseSchedule(ctx, scope, schedule.ID, "holiday")
			require.NoError(t, err)
			require.NotNil(t, paused.PausedAt)
			assert.Equal(t, "holiday", paused.PauseReason)
			assert.Nil(t, paused.NextFireAt)
			_, ok = dueSchedule(t, ctx, q, targetID)
			assert.False(t, ok, "a paused schedule is never due")
			changed, err := q.UpdateSchedule(ctx, scope, schedule.ID, domain.ScheduleChange{Cron: new("0 4 * * *")})
			require.NoError(t, err)
			assert.Nil(t, changed.NextFireAt, "a change does not end the pause")
			again, err := q.PauseSchedule(ctx, scope, schedule.ID, "still")
			require.NoError(t, err)
			assert.Equal(t, paused.PausedAt, again.PausedAt)

			resumed, err := q.ResumeSchedule(ctx, scope, schedule.ID)
			require.NoError(t, err)
			assert.Nil(t, resumed.PausedAt)
			assert.Empty(t, resumed.PauseReason)
			require.NotNil(t, resumed.NextFireAt)
			assert.True(t, resumed.NextFireAt.After(*paused.PausedAt), "the times of the pause are not made up for")

			require.NoError(t, q.DeleteSchedule(ctx, scope, schedule.ID))
			_, err = q.GetSchedule(ctx, scope, schedule.ID)
			require.ErrorIs(t, err, store.ErrScheduleNotFound)
			require.ErrorIs(t, q.DeleteSchedule(ctx, scope, schedule.ID), store.ErrScheduleNotFound)
		})
	}
}

func TestSchedulesAreListedInPages_TRIG010(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	scope := scopedProject(newID())
	targets := scheduleTargets(t, ctx, q, scope)
	var want []string
	for i := range 5 {
		schedule := &domain.Schedule{TargetKind: domain.ScheduleTargetJob, TargetID: targets[domain.ScheduleTargetJob], Name: fmt.Sprintf("s-%d", i), Cron: "@daily"}
		require.NoError(t, q.CreateSchedule(ctx, scope, schedule))
		want = append(want, schedule.ID)
	}
	slices.Reverse(want)
	require.NoError(t, q.CreateSchedule(ctx, scope, &domain.Schedule{
		TargetKind: domain.ScheduleTargetWorkflow, TargetID: targets[domain.ScheduleTargetWorkflow], Name: "w", Cron: "@daily",
	}))

	var got []string
	var cursor *domain.PageCursor
	for {
		page, err := q.ListSchedules(ctx, scope, store.ScheduleFilter{TargetKind: domain.ScheduleTargetJob, TargetID: targets[domain.ScheduleTargetJob]}, 2, cursor)
		require.NoError(t, err)
		got = append(got, lo.Map(page, func(s domain.Schedule, _ int) string { return s.ID })...)
		if len(page) < 2 {
			break
		}
		last := page[len(page)-1]
		cursor = &domain.PageCursor{CreatedAt: last.CreatedAt, ID: last.ID}
	}
	assert.Equal(t, want, got)
	all, err := q.ListSchedules(ctx, scope, store.ScheduleFilter{}, 100, nil)
	require.NoError(t, err)
	assert.Len(t, all, 6)
}

// Creates of one target run one after the other, so the last places are not given twice.
func TestScheduleLimitHoldsUnderParallelCreates_TRIG010(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	scope := scopedProject(newID())
	for kind, targetID := range scheduleTargets(t, ctx, q, scope) {
		t.Run(string(kind), func(t *testing.T) {
			const free, extra = 3, 9
			_, err := testDB.Pool.Exec(ctx, `
				INSERT INTO schedules (project_id, target_kind, target_id, name, cron, next_fire_at)
				SELECT $1, $2, $3, 'old-' || n, '@daily', now() FROM generate_series(1, $4::int) n`,
				scope.ProjectID(), kind, targetID, domain.MaxSchedulesPerTarget-free)
			require.NoError(t, err)
			var made, refused atomic.Int64
			group := tasks.New(t)
			for i := range free + extra {
				group.Go(func() {
					err := q.CreateSchedule(ctx, scope, &domain.Schedule{TargetKind: kind, TargetID: targetID, Name: fmt.Sprintf("new-%d", i), Cron: "@daily"})
					switch {
					case err == nil:
						made.Add(1)
					case errors.Is(err, store.ErrScheduleLimit):
						refused.Add(1)
					default:
						assert.NoError(t, err)
					}
				})
			}
			group.Wait()
			assert.EqualValues(t, free, made.Load())
			assert.EqualValues(t, extra, refused.Load())
		})
	}
}

func TestScheduleChecks_TRIG010(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	scope := scopedProject(newID())
	workflow := scheduledWorkflow(t, ctx, q, scope, json.RawMessage(`{"type":"object","required":["day"]}`))
	job := baseJob(newID(), scope.ProjectID())
	job.Cron, job.PayloadSchema = "", json.RawMessage(`{"type":"object","required":["day"]}`)
	require.NoError(t, q.CreateJob(ctx, job))

	for name, target := range map[string]struct {
		kind domain.ScheduleTargetKind
		id   string
	}{"job": {domain.ScheduleTargetJob, job.ID}, "workflow": {domain.ScheduleTargetWorkflow, workflow}} {
		t.Run(name, func(t *testing.T) {
			schedule := domain.Schedule{TargetKind: target.kind, TargetID: target.id, Name: "s", Cron: "@daily"}
			without, wrong, right := schedule, schedule, schedule
			wrong.Payload, right.Payload = json.RawMessage(`{"week":1}`), json.RawMessage(`{"day":1}`)
			require.ErrorIs(t, q.CreateSchedule(ctx, scope, &without), domain.ErrSchedulePayload)
			require.ErrorIs(t, q.CreateSchedule(ctx, scope, &wrong), domain.ErrSchedulePayload)
			require.NoError(t, q.CreateSchedule(ctx, scope, &right))
			_, err := q.UpdateSchedule(ctx, scope, right.ID, domain.ScheduleChange{Payload: &wrong.Payload})
			require.ErrorIs(t, err, domain.ErrSchedulePayload)

			gone := schedule
			gone.TargetID = newID()
			require.ErrorIs(t, q.CreateSchedule(ctx, scope, &gone), store.ErrScheduleTargetNotFound)
		})
	}
}

// A schedule without a time zone follows the project's, also when that changes later.
func TestScheduleFollowsTheTimeZoneOfTheProject_TRIG014(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	scope := scopedProject(newID())
	for kind, targetID := range scheduleTargets(t, ctx, q, scope) {
		follows := &domain.Schedule{TargetKind: kind, TargetID: targetID, Name: "follows", Cron: "@daily"}
		own := &domain.Schedule{TargetKind: kind, TargetID: targetID, Name: "own", Cron: "@daily", Timezone: "Asia/Tokyo"}
		require.NoError(t, q.CreateSchedule(ctx, scope, follows))
		require.NoError(t, q.CreateSchedule(ctx, scope, own))
		for _, zone := range []string{"Europe/Lisbon", "America/New_York"} {
			_, err := testDB.Pool.Exec(ctx, `INSERT INTO project_settings (project_id, timezone) VALUES ($1, $2)
				ON CONFLICT (project_id) DO UPDATE SET timezone = $2`, scope.ProjectID(), zone)
			require.NoError(t, err)
			due, err := q.TakeDueSchedules(ctx, leaderScope, 100)
			require.NoError(t, err)
			zones := lo.SliceToMap(due.Schedules, func(s store.Schedule) (string, string) { return s.Key.ID, s.Timezone })
			assert.Equal(t, zone, zones[follows.ID])
			assert.Equal(t, "Asia/Tokyo", zones[own.ID])
		}
	}
}

func TestTRIG012_DeletingTheTargetDeletesItsSchedules(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	scope := scopedProject(newID())
	targets := scheduleTargets(t, ctx, q, scope)
	for kind, targetID := range targets {
		for _, name := range []string{"a", "b"} {
			require.NoError(t, q.CreateSchedule(ctx, scope, &domain.Schedule{TargetKind: kind, TargetID: targetID, Name: name, Cron: "@daily"}))
		}
	}
	left := func(kind domain.ScheduleTargetKind) int {
		listed, err := q.ListSchedules(ctx, scope, store.ScheduleFilter{TargetKind: kind, TargetID: targets[kind]}, 100, nil)
		require.NoError(t, err)
		return len(listed)
	}

	require.NoError(t, q.DeleteJob(ctx, scope, targets[domain.ScheduleTargetJob]))
	assert.Zero(t, left(domain.ScheduleTargetJob))
	assert.Equal(t, 2, left(domain.ScheduleTargetPipeline))
	// Only the purge of its project deletes a workflow, its versions first.
	_, err := testDB.Pool.Exec(ctx, `DELETE FROM workflow_versions WHERE workflow_id = $1`, targets[domain.ScheduleTargetWorkflow])
	require.NoError(t, err)
	for kind, table := range map[domain.ScheduleTargetKind]string{domain.ScheduleTargetPipeline: "pipelines", domain.ScheduleTargetWorkflow: "workflows"} {
		_, err := testDB.Pool.Exec(ctx, `DELETE FROM `+table+` WHERE id = $1`, targets[kind])
		require.NoError(t, err)
		assert.Zero(t, left(kind), kind)
	}
}

// The cron on a job goes on making one schedule with the id of the job, beside those that were made for it.
func TestDefaultScheduleFollowsTheCronOfItsTarget_TRIG010(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateCronJob(t, ctx, q, newID())
	scope := scopedProject(job.ProjectID)
	own := &domain.Schedule{TargetKind: domain.ScheduleTargetJob, TargetID: job.ID, Name: "own", Cron: "@daily", Payload: json.RawMessage(`{}`)}
	require.NoError(t, q.CreateSchedule(ctx, scope, own))

	first, err := q.GetSchedule(ctx, scope, job.ID)
	require.NoError(t, err)
	assert.True(t, first.IsDefault())
	assert.Equal(t, "default", first.Name)
	assert.Equal(t, job.Cron, first.Cron)

	job.Cron, job.Timezone = "@hourly", "Asia/Tokyo"
	require.NoError(t, q.UpdateJob(ctx, scope, job))
	second, err := q.GetSchedule(ctx, scope, job.ID)
	require.NoError(t, err)
	assert.Equal(t, []string{"@hourly", "Asia/Tokyo"}, []string{second.Cron, second.Timezone})

	job, err = q.GetJob(ctx, job.ID)
	require.NoError(t, err)
	job.Cron = ""
	require.NoError(t, q.UpdateJob(ctx, scope, job))
	_, err = q.GetSchedule(ctx, scope, job.ID)
	require.ErrorIs(t, err, store.ErrScheduleNotFound)
	_, err = q.GetSchedule(ctx, scope, own.ID)
	require.NoError(t, err, "a schedule that was made for the job does not go with its cron")
}
