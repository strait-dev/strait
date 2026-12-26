//go:build integration

package store_test

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// environmentPair is two environments of one project.
func environmentPair(t *testing.T, q *store.Queries, project string) (first, second string) {
	t.Helper()
	ids := make([]string, 0, 2)
	for _, slug := range []string{"first", "second"} {
		env := &domain.Environment{ProjectID: project, Name: slug, Slug: slug}
		require.NoError(t, q.CreateEnvironment(t.Context(), scopedProject(project), env))
		ids = append(ids, env.ID)
	}
	return ids[0], ids[1]
}

func newEventSource(t *testing.T, q *store.Queries, project, name string) string {
	t.Helper()
	src := &domain.EventSource{ProjectID: project, Name: name, Enabled: true}
	require.NoError(t, q.CreateEventSource(t.Context(), src))
	return src.ID
}

func jobInEnvironment(t *testing.T, q *store.Queries, project, environment string) string {
	t.Helper()
	job := baseJob(newID(), project)
	job.EnvironmentID = environment
	require.NoError(t, q.CreateJob(t.Context(), job))
	return job.ID
}

func TestREST586_EventsShowWhatCameInAndWhatItDid(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)
	project := newID()
	scope := scopedProject(project)
	envA, envB := environmentPair(t, q, project)
	source := newEventSource(t, q, project, "orders")
	jobA, jobB, jobAll := jobInEnvironment(t, q, project, envA), jobInEnvironment(t, q, project, envB), jobInEnvironment(t, q, project, "")

	// A project-wide sender started a job in each environment and one of the whole project.
	sent := domain.InboundEvent{SourceID: source, DedupeKey: "order-1", Payload: json.RawMessage(`{"order": 1}`)}
	_, err := q.AcceptEvent(ctx, scope, &sent, time.Hour)
	require.NoError(t, err)
	runA, runB, runAll := newID(), newID(), newID()
	outcomes := []domain.InboundEventOutcome{
		{SubscriptionID: newID(), TargetType: "job", TargetID: jobA, Result: domain.InboundEventStarted, RunID: runA},
		{SubscriptionID: newID(), TargetType: "job", TargetID: jobB, Result: domain.InboundEventStarted, RunID: runB},
		{SubscriptionID: newID(), TargetType: "job", TargetID: jobAll, Result: domain.InboundEventStarted, RunID: runAll},
		{TargetType: "wait", Result: domain.InboundEventSent},
	}
	require.NoError(t, q.SetEventOutcomes(ctx, scope, sent.ID, outcomes))
	// A key of environment A sent one to the same source.
	private := domain.InboundEvent{SourceID: source, Payload: json.RawMessage(`{"secret": "a"}`)}
	_, err = q.AcceptEvent(store.ContextWithCallerEnvironment(ctx, envA), scope, &private, time.Hour)
	require.NoError(t, err)
	// And one with a key alone, for its own environment.
	keyed := &domain.KeyEvent{
		ProjectID: project, EventKey: "paid", Payload: json.RawMessage(`{"n":1}`), SentBy: "key-a",
		Reach: domain.EventReach{EnvironmentID: envA, Jobs: true, Pipelines: true},
	}
	require.NoError(t, q.SendKeyEvent(ctx, scope, keyed))
	// The answer of a child run is an event of the server, not of the project.
	require.NoError(t, q.SendKeyEvent(ctx, scope, &domain.KeyEvent{
		ProjectID: project, EventKey: domain.SpawnAwaitEventKeyPrefix + "x", Reach: domain.EventReach{AnyEnvironment: true, Jobs: true},
	}))

	list := func(t *testing.T, scope store.TenantScope, filter store.StoredEventFilter) []string {
		t.Helper()
		if filter.Limit == 0 {
			filter.Limit = 10
		}
		events, err := q.ListStoredEvents(ctx, scope, filter)
		require.NoError(t, err)
		for _, event := range events {
			assert.Nil(t, event.Payload, "a list leaves the payload out")
		}
		return lo.Map(events, func(e domain.StoredEvent, _ int) string { return e.ID })
	}
	inA, inB := scopedProjectEnvironment(t, project, envA), scopedProjectEnvironment(t, project, envB)

	t.Run("a list is newest first, with filters and pages", func(t *testing.T) {
		assert.Equal(t, []string{keyed.ID, private.ID, sent.ID}, list(t, scope, store.StoredEventFilter{}))
		assert.Equal(t, []string{private.ID, sent.ID}, list(t, scope, store.StoredEventFilter{SourceID: source}))
		assert.Equal(t, []string{keyed.ID}, list(t, scope, store.StoredEventFilter{EventKey: "paid"}))
		first, err := q.ListStoredEvents(ctx, scope, store.StoredEventFilter{Limit: 1})
		require.NoError(t, err)
		require.Len(t, first, 1)
		assert.Equal(t, []string{private.ID, sent.ID},
			list(t, scope, store.StoredEventFilter{Cursor: &domain.PageCursor{CreatedAt: first[0].ReceivedAt, ID: first[0].ID}}))
	})
	t.Run("a list is of the time asked for", func(t *testing.T) {
		newest, err := q.GetStoredEvent(ctx, scope, keyed.ID)
		require.NoError(t, err)
		oldest, err := q.GetStoredEvent(ctx, scope, sent.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{private.ID, sent.ID}, list(t, scope, store.StoredEventFilter{From: oldest.ReceivedAt, To: newest.ReceivedAt}))
		assert.Equal(t, []string{keyed.ID}, list(t, scope, store.StoredEventFilter{From: newest.ReceivedAt}))
		assert.Empty(t, list(t, scope, store.StoredEventFilter{To: oldest.ReceivedAt}))
	})
	t.Run("an event with no source has none", func(t *testing.T) {
		alone := domain.InboundEvent{DedupeKey: "alone", Payload: json.RawMessage(`{}`)}
		_, err := q.AcceptEvent(ctx, scope, &alone, time.Hour)
		require.NoError(t, err)
		got, err := q.GetStoredEvent(ctx, scope, alone.ID)
		require.NoError(t, err)
		assert.Empty(t, got.SourceID)
		assert.Equal(t, alone.ID, list(t, scope, store.StoredEventFilter{})[0])
		_, err = testDB.Pool.Exec(ctx, `DELETE FROM events WHERE id = $1`, alone.ID)
		require.NoError(t, err)
	})
	t.Run("an environment has what it sent and what is for all", func(t *testing.T) {
		assert.Equal(t, []string{keyed.ID, private.ID, sent.ID}, list(t, inA, store.StoredEventFilter{}))
		assert.Equal(t, []string{sent.ID}, list(t, inB, store.StoredEventFilter{}))
		for _, id := range []string{private.ID, keyed.ID} {
			_, err := q.GetStoredEvent(ctx, inB, id)
			require.ErrorIs(t, err, store.ErrInboundEventNotFound)
		}
		assert.Empty(t, list(t, scopedProject(newID()), store.StoredEventFilter{}))
		_, err := q.GetStoredEvent(ctx, scopedProject(newID()), sent.ID)
		require.ErrorIs(t, err, store.ErrInboundEventNotFound)
	})
	t.Run("a read has the payload and the outcomes in reach", func(t *testing.T) {
		got, err := q.GetStoredEvent(ctx, scope, sent.ID)
		require.NoError(t, err)
		assert.JSONEq(t, `{"order": 1}`, string(got.Payload))
		assert.Equal(t, "order-1", got.DedupeKey)
		assert.Equal(t, outcomes, got.Outcomes)

		got, err = q.GetStoredEvent(ctx, inA, sent.ID)
		require.NoError(t, err)
		shared := outcomes[2]
		shared.RunID = ""
		assert.Equal(t, []domain.InboundEventOutcome{outcomes[0], shared, outcomes[3]}, got.Outcomes)
	})
	t.Run("a read names the waits the event ended", func(t *testing.T) {
		waitID, hiddenWait := newID(), newID()
		job, err := q.GetJob(ctx, jobA)
		require.NoError(t, err)
		run, hidden := baseRun(job, newID()), baseRun(job, newID())
		for id, r := range map[string]*domain.JobRun{waitID: run, hiddenWait: hidden} {
			require.NoError(t, q.CreateRun(ctx, r))
			_, err := testDB.Pool.Exec(ctx, `
				INSERT INTO run_waits (id, event_key, project_id, environment_id, source_type, job_run_id, status, expires_at, matched_event_id)
				VALUES ($1, 'paid', $2, $3, 'job_run', $4, 'received', now(), $5)`, id, project, envA, r.ID, keyed.ID)
			require.NoError(t, err)
		}
		_, err = testDB.Pool.Exec(ctx, `UPDATE runs SET visible_until = now() - interval '1 minute' WHERE id = $1 AND kind = 'job'`, hidden.ID)
		require.NoError(t, err)

		got, err := q.GetStoredEvent(ctx, inA, keyed.ID)
		require.NoError(t, err)
		assert.Equal(t, []domain.EndedWait{{WaitID: waitID, RunID: run.ID}}, got.EndedWaits)
		assert.False(t, got.MoreEndedWaits)
		assert.Equal(t, "key-a", got.SentBy)

		waits, err := q.ListRunWaits(ctx, inA, store.RunWaitFilter{EventKey: "paid", RunID: run.ID, Limit: 10})
		require.NoError(t, err)
		require.Len(t, waits, 1)
		wait, err := q.GetRunWait(ctx, inA, waitID)
		require.NoError(t, err)
		assert.Equal(t, run.ID, wait.JobRunID)
		for _, refused := range []store.TenantScope{inB, scopedProject(newID())} {
			_, err = q.GetRunWait(ctx, refused, waitID)
			require.ErrorIs(t, err, store.ErrEventTriggerNotFound)
		}
		_, err = q.GetRunWait(ctx, scope, hiddenWait)
		require.ErrorIs(t, err, store.ErrEventTriggerNotFound)
	})
}

func TestREST588_EventSubscriptionsAreListedAndChanged(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)
	project := newID()
	scope := scopedProject(project)
	envA, envB := environmentPair(t, q, project)
	inA, inB := scopedProjectEnvironment(t, project, envA), scopedProjectEnvironment(t, project, envB)
	source, other := newEventSource(t, q, project, "one"), newEventSource(t, q, project, "two")
	jobA, jobB := jobInEnvironment(t, q, project, envA), jobInEnvironment(t, q, project, envB)
	subscribe := func(source, job string) *domain.EventSubscription {
		sub := &domain.EventSubscription{SourceID: source, TargetType: "job", TargetID: job, Enabled: true, FilterExpr: json.RawMessage(`{"a":1}`), CreatedBy: "user:1"}
		require.NoError(t, q.CreateEventSubscription(ctx, sub))
		return sub
	}
	first, second := subscribe(source, jobA), subscribe(other, jobB)
	list := func(scope store.TenantScope, filter store.EventSubscriptionFilter) []string {
		filter.Limit = 10
		subs, err := q.ListEventSubscriptions(ctx, scope, filter)
		require.NoError(t, err)
		return lo.Map(subs, func(s domain.EventSubscription, _ int) string { return s.ID })
	}
	assert.Equal(t, []string{second.ID, first.ID}, list(scope, store.EventSubscriptionFilter{}))
	assert.Equal(t, []string{first.ID}, list(scope, store.EventSubscriptionFilter{SourceID: source}))
	assert.Equal(t, []string{second.ID}, list(scope, store.EventSubscriptionFilter{TargetType: "job", TargetID: jobB}))
	assert.Equal(t, []string{first.ID}, list(inA, store.EventSubscriptionFilter{}))
	assert.Empty(t, list(scopedProject(newID()), store.EventSubscriptionFilter{}))

	t.Run("a change writes target, filter and enabled", func(t *testing.T) {
		var workflow string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `INSERT INTO workflows (project_id, environment_id, slug) VALUES ($1, $2, 'orders') RETURNING id::text`,
			project, envA).Scan(&workflow))
		change := *first
		change.TargetType, change.TargetID, change.FilterExpr, change.Enabled = "workflow", workflow, nil, false
		got, err := q.UpdateEventSubscription(ctx, inA, &change)
		require.NoError(t, err)
		assert.Equal(t, "workflow", got.TargetType)
		assert.Equal(t, workflow, got.TargetID)
		assert.Equal(t, envA, got.EnvironmentID)
		assert.Nil(t, got.FilterExpr)
		assert.False(t, got.Enabled)
		assert.Equal(t, "user:1", got.CreatedBy)
		back := *first
		_, err = q.UpdateEventSubscription(ctx, inA, &back)
		require.NoError(t, err)
	})
	t.Run("a target outside the scope is refused", func(t *testing.T) {
		foreign := mustCreateJob(t, ctx, q, newID())
		for target, scope := range map[string]store.TenantScope{jobB: inA, foreign.ID: scope, newID(): scope} {
			change := *first
			change.TargetID = target
			_, err := q.UpdateEventSubscription(ctx, scope, &change)
			require.ErrorIs(t, err, store.ErrEventSubscriptionTarget)
		}
		change := *second
		for _, scope := range []store.TenantScope{inA, scopedProject(newID())} {
			_, err := q.UpdateEventSubscription(ctx, scope, &change)
			require.ErrorIs(t, err, store.ErrEventSubscriptionNotFound)
		}
		got, err := q.GetEventSubscription(ctx, scope, first.ID)
		require.NoError(t, err)
		assert.Equal(t, jobA, got.TargetID)
	})
	t.Run("a source starts a target once", func(t *testing.T) {
		twin := subscribe(source, jobB)
		twin.TargetID = jobA
		_, err := q.UpdateEventSubscription(ctx, scope, twin)
		require.ErrorIs(t, err, store.ErrEventSubscriptionDuplicate)
	})
	t.Run("a lock keeps another change out until the transaction ends", func(t *testing.T) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		locked, err := store.New(tx).LockEventSubscription(ctx, inA, first.ID)
		require.NoError(t, err)
		assert.Equal(t, jobA, locked.TargetID)
		_, err = testDB.Pool.Exec(ctx, `SELECT 1 FROM event_subscriptions WHERE id = $1 FOR UPDATE NOWAIT`, first.ID)
		require.ErrorContains(t, err, "could not obtain lock")
		for _, refused := range []store.TenantScope{inB, scopedProject(newID())} {
			_, err = store.New(tx).LockEventSubscription(ctx, refused, first.ID)
			require.ErrorIs(t, err, store.ErrEventSubscriptionNotFound)
		}
	})
	t.Run("one whose target is gone can be turned off", func(t *testing.T) {
		gone := subscribe(source, newID())
		gone.Enabled = false
		got, err := q.UpdateEventSubscription(ctx, scope, gone)
		require.NoError(t, err)
		assert.False(t, got.Enabled)
	})
}

func TestREST587_WorkflowsAreListedTurnedOffAndArchived(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)
	f := newVersionFixture(t, domain.VersionGonePolicy("move_on"), "v1", "v2")
	foreign := scopedProject(newID())
	schedule := newID()
	_, err := testDB.Pool.Exec(ctx, `INSERT INTO schedules (id, project_id, target_kind, target_id, name, cron, next_fire_at)
		VALUES ($1, $2, 'workflow', $3, 'nightly', '0 0 * * *', now() + interval '1 hour')`, schedule, f.project, f.workflow)
	require.NoError(t, err)
	// A change makes the schedule due at once: the scheduler looks at it again and sees the workflow as it is.
	lookedAtAgain := func() bool {
		tag, err := testDB.Pool.Exec(ctx, `UPDATE schedules SET next_fire_at = now() + interval '1 hour' WHERE id = $1 AND next_fire_at <= now()`, schedule)
		require.NoError(t, err)
		return tag.RowsAffected() == 1
	}
	list := func(scope store.TenantScope, filter store.WorkflowFilter) int {
		filter.Limit = 10
		workflows, err := q.ListWorkflows(ctx, scope, filter)
		require.NoError(t, err)
		return len(workflows)
	}
	trigger := func() error {
		_, _, err := q.TriggerWorkflow(ctx, f.scope, &store.WorkflowTrigger{WorkflowID: f.workflow}, nil)
		return err
	}

	workflows, err := q.ListWorkflows(ctx, f.scope, store.WorkflowFilter{Limit: 10})
	require.NoError(t, err)
	require.Len(t, workflows, 1)
	one, err := q.GetWorkflow(ctx, f.scope, f.workflow, "")
	require.NoError(t, err)
	assert.Equal(t, *one, workflows[0])
	assert.Equal(t, "v2", workflows[0].Current.CodeVersion)

	w, changed, err := q.SetWorkflowEnabled(ctx, f.scope, f.workflow, false)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.False(t, w.Enabled)
	assert.True(t, lookedAtAgain(), "the scheduler sees that the workflow is off")
	require.ErrorIs(t, trigger(), store.ErrWorkflowDisabled)
	_, changed, err = q.SetWorkflowEnabled(ctx, f.scope, f.workflow, false)
	require.NoError(t, err)
	assert.False(t, changed)
	assert.False(t, lookedAtAgain())
	assert.Equal(t, 1, list(f.scope, store.WorkflowFilter{Enabled: lo.ToPtr(false)}))
	assert.Zero(t, list(f.scope, store.WorkflowFilter{Enabled: lo.ToPtr(true)}))
	_, _, err = q.SetWorkflowEnabled(ctx, f.scope, f.workflow, true)
	require.NoError(t, err)
	assert.True(t, lookedAtAgain())

	w, changed, err = q.SetWorkflowArchived(ctx, f.scope, f.workflow, true)
	require.NoError(t, err)
	assert.True(t, changed)
	require.NotNil(t, w.ArchivedAt)
	assert.True(t, lookedAtAgain())
	require.ErrorIs(t, trigger(), store.ErrWorkflowDisabled)
	again, changed, err := q.SetWorkflowArchived(ctx, f.scope, f.workflow, true)
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, w.ArchivedAt, again.ArchivedAt)
	assert.Equal(t, 1, list(f.scope, store.WorkflowFilter{Archived: lo.ToPtr(true)}))
	assert.Equal(t, 1, list(f.scope, store.WorkflowFilter{}))

	versions, err := q.ListWorkflowVersions(ctx, f.scope, f.workflow, 10, nil)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"v1", "v2"}, lo.Map(versions, func(v domain.WorkflowVersion, _ int) string { return v.CodeVersion }))
	version, err := q.GetWorkflowVersion(ctx, f.scope, f.workflow, f.versions["v1"])
	require.NoError(t, err)
	assert.Contains(t, versions, *version)
	assert.Equal(t, 3, version.Definition.MaxAttempts)

	_, _, err = q.SetWorkflowArchived(ctx, f.scope, f.workflow, false)
	require.NoError(t, err)
	assert.True(t, lookedAtAgain())

	inOther := scopedProjectEnvironment(t, f.project, newID())
	for _, scope := range []store.TenantScope{foreign, inOther} {
		assert.Zero(t, list(scope, store.WorkflowFilter{}))
		_, _, err = q.SetWorkflowEnabled(ctx, scope, f.workflow, false)
		require.ErrorIs(t, err, store.ErrWorkflowNotFound)
		_, err = q.ListWorkflowVersions(ctx, scope, f.workflow, 10, nil)
		require.ErrorIs(t, err, store.ErrWorkflowNotFound)
		_, err = q.GetWorkflowVersion(ctx, scope, f.workflow, f.versions["v1"])
		require.ErrorIs(t, err, store.ErrWorkflowVersionNotFound)
	}
	w, err = q.GetWorkflow(ctx, f.scope, f.workflow, "")
	require.NoError(t, err)
	assert.True(t, w.Enabled)
}

func TestREST588_CostBudgetsAreCreatedOnceAndChanged(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)
	project, org := newID(), "org-"+newID()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: org, Name: "budgets"}))
	scope, other := scopedProject(project), scopedProject(newID())
	budget := domain.CostBudget{Scope: domain.CostBudgetProject, Period: domain.CostPeriodDay, LimitMicroUSD: 100, OnBreach: domain.CostBudgetWarn}

	made, err := q.CreateCostBudget(ctx, scope, budget)
	require.NoError(t, err)
	_, err = q.CreateCostBudget(ctx, scope, budget)
	require.ErrorIs(t, err, store.ErrCostBudgetExists)
	_, err = q.CreateCostBudget(ctx, scope, domain.CostBudget{Scope: domain.CostBudgetJob, ScopeID: newID(), Period: domain.CostPeriodDay, OnBreach: domain.CostBudgetWarn})
	require.ErrorIs(t, err, store.ErrJobNotFound)
	month := budget
	month.Period = domain.CostPeriodMonth
	_, err = q.CreateCostBudget(ctx, scope, month)
	require.NoError(t, err)

	changed, err := q.UpdateCostBudget(ctx, scope, made.ID, store.CostBudgetChange{LimitMicroUSD: lo.ToPtr(int64(0))})
	require.NoError(t, err)
	assert.Zero(t, changed.LimitMicroUSD)
	assert.Equal(t, domain.CostBudgetWarn, changed.OnBreach, "an absent field stays")
	got, err := q.GetCostBudget(ctx, scope, made.ID)
	require.NoError(t, err)
	assert.Equal(t, changed, got)
	_, err = q.GetCostBudget(ctx, other, made.ID)
	require.ErrorIs(t, err, store.ErrCostBudgetNotFound)
	_, err = q.UpdateCostBudget(ctx, other, made.ID, store.CostBudgetChange{LimitMicroUSD: lo.ToPtr(int64(7))})
	require.ErrorIs(t, err, store.ErrCostBudgetNotFound)

	orgScope, strange := scopedOrg(ctx, q, org), scopedOrg(ctx, q, "org-"+newID())
	owned, err := q.CreateOrgCostBudget(ctx, orgScope, month)
	require.NoError(t, err)
	_, err = q.CreateOrgCostBudget(ctx, orgScope, month)
	require.ErrorIs(t, err, store.ErrCostBudgetExists)
	_, err = q.CreateOrgCostBudget(ctx, strange, month)
	require.ErrorIs(t, err, store.ErrCostOrganizationNotFound)
	owned, err = q.UpdateOrgCostBudget(ctx, orgScope, owned.ID, store.CostBudgetChange{OnBreach: lo.ToPtr(domain.CostBudgetBlock)})
	require.NoError(t, err)
	assert.Equal(t, domain.CostBudgetBlock, owned.OnBreach)
	got, err = q.GetOrgCostBudget(ctx, orgScope, owned.ID)
	require.NoError(t, err)
	assert.Equal(t, owned, got)
	for _, id := range []string{owned.ID, made.ID} {
		_, err = q.GetOrgCostBudget(ctx, strange, id)
		require.ErrorIs(t, err, store.ErrCostBudgetNotFound)
	}
	_, err = q.GetCostBudget(ctx, scope, owned.ID)
	require.ErrorIs(t, err, store.ErrCostBudgetNotFound, "a project key never reads the budget of the organization by id")

	// The owner of the organization works inside a project, and the budget belongs to none.
	inside := store.ProjectScopedContext(ctx, project)
	day := domain.CostBudget{Period: domain.CostPeriodDay, LimitMicroUSD: 5, OnBreach: domain.CostBudgetWarn}
	made, err = q.CreateOrgCostBudget(inside, orgScope, day)
	require.NoError(t, err)
	_, err = q.UpdateOrgCostBudget(inside, orgScope, made.ID, store.CostBudgetChange{LimitMicroUSD: lo.ToPtr(int64(6))})
	require.NoError(t, err)
	_, err = q.UpsertOrgCostBudget(inside, orgScope, day)
	require.NoError(t, err)
	require.ErrorIs(t, q.DeleteOrgCostBudget(inside, strange, made.ID), store.ErrCostBudgetNotFound)
	require.NoError(t, q.DeleteOrgCostBudget(inside, orgScope, made.ID))
}

func TestREST588_SettingsThatCouldOnlyBeMadeAreReadAndChanged(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)
	project := newID()
	scope, other := scopedProject(project), scopedProject(newID())
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-" + newID(), Name: "before"}))

	t.Run("the name of a project", func(t *testing.T) {
		before, err := q.GetProject(ctx, scope)
		require.NoError(t, err)
		after, err := q.SetProjectName(ctx, scope, "after")
		require.NoError(t, err)
		assert.Equal(t, "after", after.Name)
		assert.Equal(t, before.Slug, after.Slug)
		_, err = q.SetProjectName(ctx, other, "taken over")
		require.ErrorIs(t, err, store.ErrProjectNotFound)
	})

	t.Run("a webhook subscription", func(t *testing.T) {
		_, err := q.SetWebhookURLReview(ctx, scope, true, "user:admin")
		require.NoError(t, err)
		sub := &domain.WebhookSubscription{ProjectID: project, WebhookURL: "https://one.example.com", EventTypes: []string{"run.failed"}, Secret: "s", Active: true}
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub))
		taken := &domain.WebhookSubscription{ProjectID: project, WebhookURL: "https://taken.example.com", EventTypes: []string{"run.failed"}, Secret: "s", Active: true}
		require.NoError(t, q.CreateWebhookSubscription(ctx, taken))

		change := *sub
		change.WebhookURL, change.Active = "https://two.example.com", false
		require.ErrorIs(t, q.ChangeWebhookSubscription(ctx, other, &change), store.ErrWebhookSubscriptionNotFound)
		require.NoError(t, q.ChangeWebhookSubscription(ctx, scope, &change))
		_, err = q.LockWebhookSubscription(ctx, other, change.ID)
		require.ErrorIs(t, err, store.ErrWebhookSubscriptionNotFound)
		locked, err := q.LockWebhookSubscription(ctx, scope, change.ID)
		require.NoError(t, err)
		assert.Equal(t, change.WebhookURL, locked.WebhookURL)
		got, err := q.GetWebhookSubscriptionScoped(ctx, scope, sub.ID)
		require.NoError(t, err)
		assert.Equal(t, "https://two.example.com", got.WebhookURL)
		assert.Equal(t, "s", got.Secret)
		var approved bool
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM webhook_url_approvals
			WHERE project_id = $1 AND url_hash = webhook_url_hash('https://two.example.com'))`, project).Scan(&approved))
		assert.False(t, approved, "a change approves no address")

		page, err := q.ListWebhookSubscriptionsPage(ctx, scope, 1, nil)
		require.NoError(t, err)
		require.Len(t, page, 1)
		rest, err := q.ListWebhookSubscriptionsPage(ctx, scope, 10, &domain.PageCursor{CreatedAt: page[0].CreatedAt, ID: page[0].ID})
		require.NoError(t, err)
		require.Len(t, rest, 1)
		assert.Equal(t, sub.ID, rest[0].ID, "an inactive subscription is in the list")
		assert.False(t, rest[0].Active)

		change.WebhookURL, change.Active = taken.WebhookURL, true
		require.ErrorIs(t, q.ChangeWebhookSubscription(ctx, scope, &change), store.ErrWebhookSubscriptionDuplicate)
	})

	t.Run("the addresses that wait for review come in pages", func(t *testing.T) {
		for i, url := range []string{"https://a.example.com", "https://b.example.com", "https://c.example.com"} {
			_, err := testDB.Pool.Exec(ctx, `INSERT INTO webhook_deliveries (id, project_id, webhook_url, status, waiting_for, created_at)
				VALUES ($1, $2, $3, 'pending', 'url_approval', date_trunc('second', now()) + make_interval(secs => $4))`, newID(), project, url, i/2)
			require.NoError(t, err)
		}
		var urls []string
		var cursor *domain.PageCursor
		for {
			page, err := q.ListWaitingWebhookURLs(ctx, scope, 1, cursor)
			require.NoError(t, err)
			if len(page) == 0 {
				break
			}
			urls = append(urls, page[0].WebhookURL)
			cursor = &domain.PageCursor{CreatedAt: page[0].OldestAt, ID: page[0].ID}
		}
		assert.Equal(t, "https://c.example.com", urls[len(urls)-1])
		slices.Sort(urls)
		assert.Equal(t, []string{"https://a.example.com", "https://b.example.com", "https://c.example.com"}, urls)
		none, err := q.ListWaitingWebhookURLs(ctx, other, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, none)
	})

	t.Run("the API keys that expire soon", func(t *testing.T) {
		for name, days := range map[string]int{"soon": 3, "later": 40, "never": 0} {
			key := &domain.APIKey{ProjectID: project, Name: name, KeyHash: "hash-" + name, KeyPrefix: "strait_" + name, Scopes: []string{"jobs:read"}}
			if days > 0 {
				key.ExpiresAt = lo.ToPtr(time.Now().AddDate(0, 0, days))
			}
			require.NoError(t, q.CreateAPIKey(ctx, key))
		}
		keys, err := q.ListAPIKeysExpiringWithin(ctx, scope, 14, 10, nil)
		require.NoError(t, err)
		require.Len(t, keys, 1)
		assert.Equal(t, "soon", keys[0].Name)
		keys, err = q.ListAPIKeysExpiringWithin(ctx, other, 14, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, keys)
	})
}
