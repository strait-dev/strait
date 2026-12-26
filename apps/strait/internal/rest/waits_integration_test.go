//go:build integration

package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// workflowWait opens a wait of a workflow run for an event.
func (a *areaRoutes) workflowWait(t *testing.T, run, eventKey string) string {
	t.Helper()
	id := domain.NewIDString()
	a.exec(t, `INSERT INTO workflow_run_waits (id, run_id, step_key, project_id, kind, event_key) VALUES ($1, $2, $3, $4, 'event', $5)`,
		id, run, domain.NewIDString(), a.project, eventKey)
	return id
}

func (a *areaRoutes) jobWait(t *testing.T, run, eventKey string) string {
	t.Helper()
	id := domain.NewIDString()
	a.exec(t, `INSERT INTO run_waits (id, event_key, project_id, source_type, job_run_id, status, expires_at)
		VALUES ($1, $2, $3, 'job_run', $4, 'waiting', now() + interval '1 hour')`, id, eventKey, a.project, run)
	return id
}

func TestREST586_WaitsOfEveryKindOfRun(t *testing.T) {
	a := newAreaRoutes(t)
	key := a.key(t, a.project, "", domain.PermissionRunsRead)
	jobRun, workflowRun := a.run(t, domain.RunKindJob), a.run(t, domain.RunKindWorkflow)
	ofJob := public(domain.IDPrefixRunWait, a.jobWait(t, jobRun, "paid"))
	ofWorkflow := public(domain.IDPrefixWorkflowWait, a.workflowWait(t, workflowRun, "paid"))
	shipped := public(domain.IDPrefixWorkflowWait, a.workflowWait(t, workflowRun, "shipped"))
	list := func(query string) Page[domain.EventTrigger] {
		return answered[Page[domain.EventTrigger]](t, a.bearer(http.MethodGet, "/v2/waits?"+query, key, ""), http.StatusOK)
	}
	ids := func(query string) []string {
		found := []string{}
		for _, wait := range list(query).Data {
			found = append(found, wait.ID)
		}
		return found
	}

	assert.Equal(t, []string{shipped, ofWorkflow, ofJob}, ids(""))
	assert.Equal(t, []string{ofWorkflow, ofJob}, ids("key=paid"))
	assert.Equal(t, []string{ofWorkflow}, ids("key=paid&run_id="+public(domain.IDPrefixRun, workflowRun)))
	assert.Equal(t, []string{ofJob}, ids("run_id="+public(domain.IDPrefixRun, jobRun)))
	first := list("key=paid&limit=1")
	require.True(t, first.HasMore)
	assert.Equal(t, []string{ofJob}, ids("key=paid&limit=1&cursor="+*first.NextCursor))

	for wait, run := range map[string]string{ofJob: jobRun, ofWorkflow: workflowRun} {
		one := answered[domain.EventTrigger](t, a.bearer(http.MethodGet, "/v2/waits/"+wait, key, ""), http.StatusOK)
		assert.Equal(t, wait, one.ID)
		assert.Contains(t, []string{one.JobRunID, one.WorkflowRunID}, public(domain.IDPrefixRun, run))
	}
	assert.Equal(t, "wait not found", refusal(t, a.bearer(http.MethodGet, "/v2/waits/"+public(domain.IDPrefixRun, jobRun), key, ""), http.StatusNotFound))
}

// The wait of a workflow run was not in the table that the cancel wrote, so it answered 500 and the run went on.
func TestREST586_TheCancelOfAWorkflowWaitEndsItsRun(t *testing.T) {
	a := newAreaRoutes(t)
	key := a.key(t, a.project, "", domain.PermissionRunsWrite)
	run := a.run(t, domain.RunKindWorkflow)
	a.exec(t, `UPDATE runs SET state = 'waiting' WHERE id = $1`, run)
	wait, beside := a.workflowWait(t, run, "paid"), a.workflowWait(t, run, "shipped")
	published := 0
	a.srv.pubsub = &mockPublisher{publishFn: func(_ context.Context, channel string, _ []byte) error {
		if channel == eventTriggerChannel(wait) {
			published++
		}
		return nil
	}}
	path := "/v2/waits/" + public(domain.IDPrefixWorkflowWait, wait) + "/cancel"

	canceled := answered[domain.EventTrigger](t, a.bearer(http.MethodPost, path, key, ""), http.StatusOK)
	assert.Equal(t, domain.EventTriggerStatusCanceled, canceled.Status)
	assert.Equal(t, public(domain.IDPrefixWorkflowWait, wait), canceled.ID)
	assert.Equal(t, 1, published)
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'canceled'`, run))
	assert.Equal(t, 2, a.count(t, `SELECT count(*) FROM workflow_run_waits WHERE id = ANY($1::uuid[]) AND state = 'canceled'`, []string{wait, beside}))
	assert.Equal(t, 1, a.entries(t, domain.AuditActionEventTriggerCancelled, wait))

	assert.Equal(t, messageWaitEnded, refusal(t, a.bearer(http.MethodPost, path, key, ""), http.StatusConflict))
}
