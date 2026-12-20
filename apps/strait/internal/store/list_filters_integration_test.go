//go:build integration

package store_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// REST-588: one list has the waits of runs of every kind. A workflow run's sleep is no wait for an event.
func TestREST588_TheListOfWaitsHasTheWaitsOfWorkflowRuns(t *testing.T) {
	a := newAnyRuns(t)
	environment := &domain.Environment{ProjectID: a.project, Name: "qa", Slug: "qa"}
	require.NoError(t, a.q.CreateEnvironment(a.ctx, a.scope, environment))
	workflowRun := a.add(domain.RunKindWorkflow, domain.RunStateWaiting, map[string]any{"environment_id": environment.ID})
	hiddenRun := a.add(domain.RunKindWorkflow, domain.RunStateDeadLetter, map[string]any{"visible_until": time.Now().Add(-time.Minute)})
	jobRun := a.add(domain.RunKindJob, domain.RunStateWaiting, nil)

	at := func(second int) time.Time { return a.base.Add(time.Duration(second) * time.Second) }
	workflowWait := func(run, kind, state, key string, second int, due, closed *time.Time) string {
		t.Helper()
		id := newID()
		_, err := testDB.Pool.Exec(a.ctx, `
			INSERT INTO workflow_run_waits (id, run_id, step_key, project_id, environment_id, kind, state, event_key, filter, due_at, opened_at, closed_at)
			VALUES ($1, $2, gen_random_uuid(), $3, $4, $5, $6, NULLIF($7, ''), '{"a": 1}', $8, $9, $10)`,
			id, run, a.project, environment.ID, kind, state, key, due, at(second), closed)
		require.NoError(t, err)
		return id
	}
	open := workflowWait(workflowRun, "event", "open", "paid", 5, lo.ToPtr(at(65)), nil)
	endless := workflowWait(workflowRun, "event", "open", "paid", 1, nil, nil)
	resolved := workflowWait(workflowRun, "event", "resolved", "paid", 3, nil, lo.ToPtr(at(9)))
	expired := workflowWait(workflowRun, "event", "expired", "other", 7, lo.ToPtr(at(8)), lo.ToPtr(at(8)))
	workflowWait(workflowRun, "sleep", "open", "", 6, lo.ToPtr(at(60)), nil)
	hidden := workflowWait(hiddenRun, "event", "open", "paid", 6, nil, nil)
	ofJob := newID()
	_, err := testDB.Pool.Exec(a.ctx, `
		INSERT INTO run_waits (id, event_key, project_id, source_type, job_run_id, status, requested_at, expires_at)
		VALUES ($1, 'paid', $2, 'job_run', $3, 'waiting', $4, now())`, ofJob, a.project, jobRun, at(4))
	require.NoError(t, err)

	inEnvironment := scopedProjectEnvironment(t, a.project, environment.ID)
	for name, tc := range map[string]struct {
		scope  store.TenantScope
		filter store.RunWaitFilter
		want   []string
	}{
		"all":                  {a.scope, store.RunWaitFilter{}, []string{expired, open, ofJob, resolved, endless}},
		"waiting":              {a.scope, store.RunWaitFilter{Status: "waiting"}, []string{open, ofJob, endless}},
		"received":             {a.scope, store.RunWaitFilter{Status: "received"}, []string{resolved}},
		"a status of none":     {a.scope, store.RunWaitFilter{Status: "open"}, nil},
		"key":                  {a.scope, store.RunWaitFilter{EventKey: "paid"}, []string{open, ofJob, resolved, endless}},
		"workflow run":         {a.scope, store.RunWaitFilter{RunID: workflowRun, Status: "timed_out"}, []string{expired}},
		"job run":              {a.scope, store.RunWaitFilter{RunID: jobRun}, []string{ofJob}},
		"run that is no id":    {a.scope, store.RunWaitFilter{RunID: "x"}, nil},
		"source workflow runs": {a.scope, store.RunWaitFilter{SourceType: domain.EventSourceWorkflowRun}, []string{expired, open, resolved, endless}},
		"source job runs":      {a.scope, store.RunWaitFilter{SourceType: domain.EventSourceJobRun}, []string{ofJob}},
		"environment":          {inEnvironment, store.RunWaitFilter{}, []string{expired, open, resolved, endless}},
		"another environment":  {scopedProjectEnvironment(t, a.project, newID()), store.RunWaitFilter{}, nil},
		"another project":      {scopedProject(newID()), store.RunWaitFilter{}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var walked []string
			tc.filter.Limit = 2
			for {
				page, err := a.q.ListRunWaits(a.ctx, tc.scope, tc.filter)
				require.NoError(t, err)
				walked = append(walked, lo.Map(page, func(w domain.EventTrigger, _ int) string { return w.ID })...)
				if len(page) < 2 {
					break
				}
				last := page[len(page)-1]
				tc.filter.Cursor = &domain.PageCursor{CreatedAt: last.RequestedAt, ID: last.ID}
			}
			assert.Equal(t, tc.want, walked)
		})
	}

	wait, err := a.q.GetRunWait(a.ctx, inEnvironment, open)
	require.NoError(t, err)
	assert.Equal(t, []string{workflowRun, "", domain.EventSourceWorkflowRun, "waiting", "paid", environment.ID},
		[]string{wait.WorkflowRunID, wait.JobRunID, wait.SourceType, wait.Status, wait.EventKey, wait.EnvironmentID})
	assert.Equal(t, 60, wait.TimeoutSecs)
	assert.True(t, wait.ExpiresAt.Equal(at(65)))
	assert.JSONEq(t, `{"a": 1}`, string(wait.FilterExpr))
	assert.Nil(t, wait.ReceivedAt)
	wait, err = a.q.GetRunWait(a.ctx, a.scope, resolved)
	require.NoError(t, err)
	assert.True(t, wait.ReceivedAt.Equal(at(9)))
	assert.True(t, wait.ExpiresAt.IsZero(), "it has no timeout")
	wait, err = a.q.GetRunWait(a.ctx, a.scope, ofJob)
	require.NoError(t, err)
	assert.Equal(t, jobRun, wait.JobRunID)
	for id, scope := range map[string]store.TenantScope{
		hidden: a.scope, endless: scopedProject(newID()), expired: scopedProjectEnvironment(t, a.project, newID()), "x": a.scope,
	} {
		_, err := a.q.GetRunWait(a.ctx, scope, id)
		require.ErrorIs(t, err, store.ErrEventTriggerNotFound)
	}

	old, err := a.q.ListEventTriggersByProjectScoped(a.ctx, a.scope, "", "", "", 10, nil)
	require.NoError(t, err)
	require.Len(t, old, 1, "the list of the steps and job runs stays as it was")
}

// REST-029: the event of a run says the kind of the run, so that its target gets the prefix of that kind.
func TestREST029_TheEventsOfARunNameItsKind(t *testing.T) {
	f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
	ctx, q := t.Context(), mustStore(t)
	job := mustCreateJob(t, ctx, q, f.project)
	jobRun := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, jobRun))
	workflowRun := newID()
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, payload, attempt, max_attempts)
		VALUES ($1, $2, 'workflow', 'queued', 'http', $3, $4, '{}', 1, 3)`, workflowRun, f.project, f.workflow, f.versions["v1"])
	require.NoError(t, err)
	for _, id := range []string{jobRun.ID, workflowRun} {
		require.NoError(t, q.UpdateRunStatus(ctx, id, domain.RunStateQueued, domain.RunStateCanceled, nil))
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET state = 'dead_letter', failure_reason = 'job_error' WHERE id = $1 AND kind <> 'pipeline'`, id)
		require.NoError(t, err)
		require.NoError(t, q.PurgeDLQRun(ctx, f.scope, id))
	}

	kinds := func(run string) map[string]string {
		rows, err := testDB.Pool.Query(ctx, `SELECT topic, payload FROM event_outbox WHERE aggregate_id = $1`, run)
		require.NoError(t, err)
		defer rows.Close()
		found := map[string]string{}
		for rows.Next() {
			var topic string
			var payload []byte
			require.NoError(t, rows.Scan(&topic, &payload))
			var event struct{ Kind string }
			require.NoError(t, json.Unmarshal(payload, &event))
			found[topic] = event.Kind
		}
		require.NoError(t, rows.Err())
		return found
	}
	assert.Equal(t, map[string]string{"run.created": "job", "run.state_changed": "job", "run.deleted": "job"}, kinds(jobRun.ID))
	assert.Equal(t, map[string]string{"run.state_changed": "workflow", "run.deleted": "workflow"}, kinds(workflowRun))
}

// EVT-149: the id of a review is made from the project and the URL, so it is the same on each read, is no secret of
// the URL, and approves the URL in its own project alone.
func TestEVT149_TheIDOfAURLReviewIsDerived(t *testing.T) {
	f := newReviewFixture(t)
	ctx := t.Context()
	queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
	waiting := f.waiting()
	require.Len(t, waiting, 1)

	project := uuid.MustParse(f.scope.ProjectID())
	sum := sha256.Sum256(append(project[:], reviewedURL...))
	var want uuid.UUID
	copy(want[:], sum[:])
	want[6], want[8] = want[6]&0x0f|0x80, want[8]&0x3f|0x80
	assert.Equal(t, want.String(), waiting[0].ID)
	_, err := domain.EncodeID(domain.IDPrefixWebhookURLReview, want)
	require.NoError(t, err)

	queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
	assert.Equal(t, waiting[0].ID, f.waiting()[0].ID)
	for _, id := range []string{newID(), "x", fmt.Sprintf("%x", sum)} {
		_, err := f.q.ApproveWebhookURL(ctx, f.scope, id, "user:admin")
		require.ErrorIs(t, err, store.ErrWebhookURLNotWaiting)
	}
	_, err = f.q.ApproveWebhookURL(ctx, scopedProject(newID()), want.String(), "user:admin")
	require.ErrorIs(t, err, store.ErrWebhookURLNotWaiting)
	approved, err := f.q.ApproveWebhookURL(ctx, f.scope, want.String(), "user:admin")
	require.NoError(t, err)
	assert.Equal(t, reviewedURL, approved.WebhookURL)
	assert.Empty(t, f.waiting())
}

func TestREST588_RunsOfASchedule(t *testing.T) {
	a := newAnyRuns(t)
	schedule := newID()
	job := a.add(domain.RunKindJob, domain.RunStateCompleted, map[string]any{"schedule_id": schedule})
	pipeline := a.add(domain.RunKindPipeline, domain.RunStateFailed, map[string]any{"schedule_id": schedule})
	a.add(domain.RunKindJob, domain.RunStateCompleted, map[string]any{"schedule_id": newID()})
	a.add(domain.RunKindJob, domain.RunStateCompleted, nil)

	assert.Equal(t, newestFirst(job, pipeline), a.list(a.scope, store.RunFilter{ScheduleID: schedule}))
	assert.Equal(t, []string{pipeline}, a.list(a.scope, store.RunFilter{ScheduleID: schedule, Statuses: []domain.RunStateName{domain.RunStateFailed}}))
	assert.Empty(t, a.list(a.scope, store.RunFilter{ScheduleID: "x"}))
	assert.Empty(t, a.list(scopedProject(newID()), store.RunFilter{ScheduleID: schedule}))
}

func TestREST588_DeadLettersByKindReasonAndTime(t *testing.T) {
	a := newAnyRuns(t)
	job := a.add(domain.RunKindJob, domain.RunStateDeadLetter, nil)
	workflow := a.add(domain.RunKindWorkflow, domain.RunStateDeadLetter, map[string]any{"failure_reason": "crash"})
	hidden := a.add(domain.RunKindJob, domain.RunStateDeadLetter, map[string]any{"visible_until": time.Now().Add(-time.Minute)})
	a.add(domain.RunKindJob, domain.RunStateFailed, nil)

	list := func(scope store.TenantScope, filter store.DeadLetterFilter) []string {
		t.Helper()
		rows, err := a.q.ListDeadLetters(a.ctx, scope, filter)
		require.NoError(t, err)
		return lo.Map(rows, func(r domain.JobRun, _ int) string { return r.ID })
	}
	second := func(n int) time.Time { return a.base.Add(time.Duration(n) * time.Second) }
	assert.Equal(t, newestFirst(job, workflow, hidden), list(a.scope, store.DeadLetterFilter{}))
	assert.Equal(t, newestFirst(job, workflow), list(a.scope, store.DeadLetterFilter{Masked: lo.ToPtr(false)}))
	assert.Equal(t, []string{workflow}, list(a.scope, store.DeadLetterFilter{Kinds: []domain.RunKind{domain.RunKindWorkflow}}))
	assert.Equal(t, []string{workflow}, list(a.scope, store.DeadLetterFilter{TargetID: a.targets[domain.RunKindWorkflow]}))
	assert.Equal(t, []string{workflow}, list(a.scope, store.DeadLetterFilter{FailureReasons: []domain.FailureReason{"crash", "unreachable"}}))
	assert.Equal(t, []string{workflow}, list(a.scope, store.DeadLetterFilter{From: second(1), To: second(2)}))
	assert.Empty(t, list(scopedProject(newID()), store.DeadLetterFilter{}))
	assert.Empty(t, list(scopedProjectEnvironment(t, a.project, newID()), store.DeadLetterFilter{}))
}

func TestREST588_DeliveriesOfOneSubscription(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)
	project := newID()
	one, two := subscribe(t, q, project, "https://one.example.com"), subscribe(t, q, project, "https://two.example.com")
	want := queueFor(t, q, one, domain.WebhookStatusPending)
	queueFor(t, q, two, domain.WebhookStatusPending)

	list := func(scope store.TenantScope, filter store.WebhookDeliveryFilter) []string {
		t.Helper()
		filter.Limit = 10
		rows, err := q.ListWebhookDeliveriesFiltered(ctx, scope, filter)
		require.NoError(t, err)
		return lo.Map(rows, func(d domain.WebhookDelivery, _ int) string { return d.ID })
	}
	scope := scopedProject(project)
	assert.Equal(t, []string{want}, list(scope, store.WebhookDeliveryFilter{SubscriptionID: one.ID}))
	assert.Len(t, list(scope, store.WebhookDeliveryFilter{}), 2)
	assert.Empty(t, list(scope, store.WebhookDeliveryFilter{SubscriptionID: one.ID, Status: domain.WebhookStatusDelivered}))
	assert.Empty(t, list(scopedProject(newID()), store.WebhookDeliveryFilter{SubscriptionID: one.ID}))
}
