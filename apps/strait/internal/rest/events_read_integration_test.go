//go:build integration

package rest

import (
	"fmt"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// source makes an event source of the project.
func (a *areaRoutes) source(t *testing.T, name string) *domain.EventSource {
	t.Helper()
	source := &domain.EventSource{ProjectID: a.project, Name: name, Enabled: true}
	require.NoError(t, a.admin.CreateEventSource(t.Context(), source))
	return source
}

// startsJob makes the event trigger of a source that starts a job.
func (a *areaRoutes) startsJob(t *testing.T, source *domain.EventSource, job *domain.Job) *domain.EventSubscription {
	t.Helper()
	trigger := &domain.EventSubscription{SourceID: source.ID, TargetType: fieldJob, TargetID: job.ID, Enabled: true, CreatedBy: "ana"}
	require.NoError(t, a.admin.CreateEventSubscription(t.Context(), trigger))
	return trigger
}

// send sends an event and returns its public id.
func (a *areaRoutes) send(t *testing.T, key, body string) string {
	t.Helper()
	sent := answered[SendEventsResponse](t, a.bearer(http.MethodPost, "/v2/events", key, body), http.StatusCreated)
	id, err := uuidOf(domain.IDPrefixInboundEvent, sent.EventID)
	require.NoError(t, err)
	return public(domain.IDPrefixInboundEvent, id)
}

func TestREST586_EventsShowWhatCameInAndWhatItDid(t *testing.T) {
	a := newAreaRoutes(t)
	source, other := a.source(t, "orders"), a.source(t, "returns")
	trigger := a.startsJob(t, source, a.job)
	key := a.key(t, a.project, "", domain.PermissionEventsSend, domain.PermissionEventsRead)
	list := func(query string) Page[EventResponse] {
		return answered[Page[EventResponse]](t, a.bearer(http.MethodGet, "/v2/events?"+query, key, ""), http.StatusOK)
	}
	ids := func(query string) []string {
		var found []string
		for _, e := range list(query).Data {
			found = append(found, e.ID)
		}
		return found
	}

	ordered := a.send(t, key, `{"source":"orders","dedupe_key":"o-1","payload":{"order":7}}`)
	returned := a.send(t, key, `{"source":"returns","payload":{}}`)
	paid := a.send(t, key, `{"key":"paid","payload":{"total":12}}`)
	paidID, err := uuidOf(domain.IDPrefixInboundEvent, paid)
	require.NoError(t, err)
	run := a.run(t, domain.RunKindJob)
	wait := domain.NewIDString()
	a.exec(t, `INSERT INTO run_waits (id, event_key, project_id, source_type, job_run_id, status, expires_at, matched_event_id)
		VALUES ($1, 'paid', $2, 'job_run', $3, 'received', now(), $4)`, wait, a.project, run, paidID)

	assert.Equal(t, []string{paid, returned, ordered}, ids(""))
	first := list("limit=2")
	require.True(t, first.HasMore)
	assert.Equal(t, []string{ordered}, ids("limit=2&cursor="+*first.NextCursor))
	assert.Equal(t, []string{ordered}, ids("event_source_id="+public(domain.IDPrefixEventSource, source.ID)))
	assert.Equal(t, []string{returned}, ids("event_source_id="+other.ID))
	assert.Equal(t, []string{paid}, ids("key=paid"))
	assert.Empty(t, ids("to="+url.QueryEscape(time.Now().Add(-time.Hour).Format(time.RFC3339))))
	assert.Len(t, ids("from="+url.QueryEscape(time.Now().Add(-time.Hour).Format(time.RFC3339))), 3)
	for query, code := range map[string]int{"from=soon": 400, "event_source_id=nope": 400, "event_source_id=" + paid: 404} {
		assert.Equal(t, code, a.bearer(http.MethodGet, "/v2/events?"+query, key, "").Code, query)
	}

	one := answered[EventDetail](t, a.bearer(http.MethodGet, "/v2/events/"+ordered, key, ""), http.StatusOK)
	assert.Equal(t, "o-1", one.DedupeKey)
	assert.Equal(t, public(domain.IDPrefixEventSource, source.ID), one.EventSourceID)
	assert.JSONEq(t, `{"order":7}`, string(one.Payload))
	assert.Empty(t, one.EndedWaits)
	require.Len(t, one.Outcomes, 1)
	outcome := one.Outcomes[0]
	assert.Equal(t, public(domain.IDPrefixEventTrigger, trigger.ID), outcome.EventTriggerID)
	assert.Equal(t, new(publicTarget(fieldJob, a.job.ID)), outcome.Target)
	require.Equal(t, domain.InboundEventStarted, outcome.Result, outcome.Reason)
	started, err := uuidOf(domain.IDPrefixRun, outcome.RunID)
	require.NoError(t, err)
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND definition_id = $2`, started, a.job.ID))

	one = answered[EventDetail](t, a.bearer(http.MethodGet, "/v2/events/"+paid, key, ""), http.StatusOK)
	assert.Equal(t, "paid", one.Key)
	assert.Empty(t, one.EventSourceID)
	assert.Equal(t, []EventWait{{WaitID: public(domain.IDPrefixRunWait, wait), RunID: public(domain.IDPrefixRun, run)}}, one.EndedWaits)
	assert.False(t, one.MoreEndedWaits)
}

func TestREST586_EventsStayInTheirProjectAndEnvironment(t *testing.T) {
	a := newAreaRoutes(t)
	other := &domain.Environment{ProjectID: a.project, Name: "Live", Slug: "live"}
	require.NoError(t, a.admin.CreateEnvironment(t.Context(), testutil.AccessProjectScope(a.project), other))
	scopes := []string{domain.PermissionEventsSend, domain.PermissionEventsRead}
	staging, live, stranger := a.key(t, a.project, a.env, scopes...), a.key(t, a.project, other.ID, scopes...), a.key(t, a.theirs, "", scopes...)
	whole, writer := a.key(t, a.project, "", scopes...), a.key(t, a.project, "", domain.PermissionEventsSend)

	sent := a.send(t, staging, `{"key":"paid"}`)
	assert.Equal(t, []int{200, 200, 404, 404, 403}, a.statuses(http.MethodGet, "/v2/events/"+sent, "", whole, staging, live, stranger, writer))
	assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodGet, "/v2/events", writer, "").Code)
	for key, seen := range map[string]int{whole: 1, staging: 1, live: 0, stranger: 0} {
		page := answered[Page[EventResponse]](t, a.bearer(http.MethodGet, "/v2/events", key, ""), http.StatusOK)
		assert.Len(t, page.Data, seen)
		for _, e := range page.Data {
			assert.Equal(t, public(domain.IDPrefixEnvironment, a.env), e.EnvironmentID)
		}
	}
}

func eventTriggerPath(trigger *domain.EventSubscription) string {
	return "/v2/event-triggers/" + public(domain.IDPrefixEventTrigger, trigger.ID)
}

func TestREST588_EventTriggerIsReadAndChanged(t *testing.T) {
	a := newAreaRoutes(t)
	source := a.source(t, "orders")
	trigger := a.startsJob(t, source, a.job)
	key := a.key(t, a.project, "", domain.PermissionEventsRead, domain.PermissionEventsWrite, domain.PermissionJobsTrigger, domain.PermissionWorkflowsTrigger)
	path := eventTriggerPath(trigger)
	change := func(body string) EventTriggerResponse {
		return answered[EventTriggerResponse](t, a.bearer(http.MethodPatch, path, key, body), http.StatusOK)
	}

	was := answered[EventTriggerResponse](t, a.bearer(http.MethodGet, path, key, ""), http.StatusOK)
	assert.Equal(t, publicTarget(fieldJob, a.job.ID), was.Target)
	assert.Equal(t, public(domain.IDPrefixEventSource, source.ID), was.EventSourceID)
	assert.True(t, was.Enabled)
	assert.Nil(t, was.Filter)

	const filter = `{"eq":[["total","10"]],"has":["order"]}`
	// A field that is left out stays, and null clears the filter.
	filtered := change(`{"filter":` + filter + `}`)
	assert.JSONEq(t, filter, string(filtered.Filter))
	assert.Equal(t, was.Target, filtered.Target)
	assert.True(t, filtered.Enabled)
	// The same filter written another way, and nothing at all, change nothing.
	assert.Equal(t, filtered, change(`{"filter": { "has":["order"], "eq":[ ["total","10"] ] }, "enabled":true}`))
	assert.Equal(t, filtered, change(`{}`))
	assert.Equal(t, 1, a.entries(t, domain.AuditActionEventSubscriptionUpdated, trigger.ID))

	moved := change(fmt.Sprintf(`{"target":{"kind":"workflow","id":%q},"filter":null}`, public(domain.IDPrefixWorkflow, a.workflow)))
	assert.Equal(t, publicTarget(fieldWorkflow, a.workflow), moved.Target)
	assert.Nil(t, moved.Filter)
	assert.False(t, change(`{"enabled":false}`).Enabled)
	assert.Equal(t, 3, a.entries(t, domain.AuditActionEventSubscriptionUpdated, trigger.ID))

	again := a.startsJob(t, source, a.job)
	assert.Equal(t, http.StatusConflict, a.bearer(http.MethodPatch, eventTriggerPath(again), key,
		fmt.Sprintf(`{"target":{"kind":"workflow","id":%q}}`, a.workflow)).Code, "a source starts a target one time")
	for body, code := range map[string]int{
		`{"target":null}`: 400, `{"enabled":null}`: 400, `{"filter":{"gt":1}}`: 400, `{"source_id":"x"}`: 422,
		`{"target":{"kind":"agent","id":"x"}}`: 400, `{"target":{"kind":"job","id":"x"}}`: 400,
		`{"target":{"kind":"job","id":"` + a.workflow + `"}}`: 404,
	} {
		rec := a.bearer(http.MethodPatch, path, key, body)
		assert.Equal(t, code, rec.Code, "%s: %s", body, rec.Body.String())
	}
}

// An event starts the target for its sender, so a change that lets it asks for the permission to trigger the target.
func TestREST571_ChangeOfAnEventTriggerAsksForTheTriggerOfItsTarget(t *testing.T) {
	a := newAreaRoutes(t)
	source := a.source(t, "orders")
	trigger := a.startsJob(t, source, a.job)
	path := eventTriggerPath(trigger)
	write := a.key(t, a.project, "", domain.PermissionEventsWrite)
	jobs := a.key(t, a.project, "", domain.PermissionEventsWrite, domain.PermissionJobsTrigger)
	reader := a.key(t, a.project, "", domain.PermissionEventsRead, domain.PermissionJobsTrigger)
	pipeline := fmt.Sprintf(`{"target":{"kind":"pipeline","id":%q}}`, a.pipeline)

	assert.Equal(t, []int{403, 403}, a.statuses(http.MethodPatch, path, pipeline, write, jobs))
	assert.Equal(t, []int{403, 403, 200}, a.statuses(http.MethodPatch, path, `{"filter":{"has":["a"]}}`, write, reader, jobs))
	// Whoever may write triggers may stop one, and may not let it start again.
	assert.Equal(t, []int{200, 200}, a.statuses(http.MethodPatch, path, `{"enabled":false}`, write, jobs))
	assert.Equal(t, []int{403, 200}, a.statuses(http.MethodPatch, path, `{"enabled":true}`, write, jobs))
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM event_subscriptions WHERE id = $1 AND target_id = $2 AND enabled`, trigger.ID, a.job.ID))
}

func TestREST588_EventTriggersStayInTheirProjectAndEnvironment(t *testing.T) {
	a := newAreaRoutes(t)
	source := a.source(t, "orders")
	whole, staged := a.startsJob(t, source, a.job), a.startsJob(t, source, a.envJob)
	other := &domain.Environment{ProjectID: a.project, Name: "Live", Slug: "live"}
	require.NoError(t, a.admin.CreateEnvironment(t.Context(), testutil.AccessProjectScope(a.project), other))
	scopes := []string{domain.PermissionEventsRead, domain.PermissionEventsWrite, domain.PermissionJobsTrigger}
	staging, live, stranger := a.key(t, a.project, a.env, scopes...), a.key(t, a.project, other.ID, scopes...), a.key(t, a.theirs, "", scopes...)
	const off = `{"enabled":false}`

	assert.Equal(t, []int{200, 404, 404}, a.statuses(http.MethodGet, eventTriggerPath(staged), "", staging, live, stranger))
	assert.Equal(t, []int{200, 404, 404}, a.statuses(http.MethodPatch, eventTriggerPath(staged), off, staging, live, stranger))
	// A key of one environment reads a trigger of the whole project and does not change it.
	assert.Equal(t, []int{200, 200, 404}, a.statuses(http.MethodGet, eventTriggerPath(whole), "", staging, live, stranger))
	assert.Equal(t, []int{403, 403, 404}, a.statuses(http.MethodPatch, eventTriggerPath(whole), off, staging, live, stranger))
	// It moves its own to no target outside of its environment.
	rec := a.bearer(http.MethodPatch, eventTriggerPath(staged), staging, fmt.Sprintf(`{"target":{"kind":"job","id":%q}}`, a.job.ID))
	assert.Contains(t, []int{http.StatusForbidden, http.StatusNotFound}, rec.Code, rec.Body.String())
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM event_subscriptions WHERE id = $1 AND enabled`, whole.ID))
}

// publicTarget is a target as an answer shows it.
func publicTarget(kind, id string) Target {
	return targetOf(kind, public(runTargetPrefixes[kind], id))
}
