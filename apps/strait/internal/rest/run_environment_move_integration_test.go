//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// boundProject is a project with the environments aa and bb, a key bound to each
// and a key bound to none.
type boundProject struct {
	appRoleAPI
	id              string
	aaID, bbID      string
	aa, bb, project string
}

func newBoundProject(t *testing.T, name string) boundProject {
	t.Helper()
	ctx := context.Background()
	p := boundProject{appRoleAPI: newAppRoleAPI(t), id: testutil.ID(name)}
	require.NoError(t, p.admin.CreateProject(ctx, &domain.Project{ID: p.id, OrgID: "org-" + name, Name: name}))
	scope, err := store.NewProjectScope(p.id)
	require.NoError(t, err)

	key := func(keyName, environmentID string) string {
		body := map[string]any{
			"project_id": p.id, "name": keyName, "expires_in_days": 1,
			"scopes": []string{
				domain.PermissionJobsRead, domain.PermissionJobsWrite, domain.PermissionJobsTrigger,
				domain.PermissionRunsRead, domain.PermissionRunsWrite, domain.PermissionStatsRead,
				domain.PermissionWebhooksRead, domain.PermissionWebhooksWrite, domain.PermissionDeadLettersReplay,
				domain.PermissionPipelinesRead, domain.PermissionPipelinesWrite, domain.PermissionPipelinesTrigger,
				domain.PermissionEventsRead, domain.PermissionEventsWrite, domain.PermissionEventsSend, domain.PermissionLogDrainsRead, domain.PermissionLogDrainsWrite,
				domain.PermissionDeploymentsRead, domain.PermissionDeploymentsWrite, domain.PermissionWorkersRead, domain.PermissionWorkersWrite,
				domain.PermissionNotificationsRead, domain.PermissionNotificationsWrite, domain.PermissionDeadLettersRead,
			},
		}
		if environmentID != "" {
			body["environment_id"] = environmentID
		}
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		rec := p.internal(http.MethodPost, "/v2/api-keys", p.id, string(raw))
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var created CreateAPIKeyResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
		return created.Key
	}
	environment := func(slug string) string {
		env := &domain.Environment{Name: slug, Slug: slug}
		require.NoError(t, p.admin.CreateEnvironment(ctx, scope, env))
		return env.ID
	}
	p.aaID, p.bbID = environment("aa"), environment("bb")
	p.aa, p.bb, p.project = key("aa", p.aaID), key("bb", p.bbID), key("project", "")
	return p
}

// send sends a request with key and returns the id of the row in the answer.
func (p boundProject) send(t *testing.T, method, path, key string, body any, want int) string {
	t.Helper()
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		require.NoError(t, err)
	}
	rec := p.bearer(method, path, key, string(raw))
	require.Equal(t, want, rec.Code, "%s %s: %s", method, path, rec.Body.String())
	var row struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &row)
	return row.ID
}

// ids lists the ids in the data of a paginated answer.
func (p boundProject) ids(t *testing.T, path, key string) []string {
	t.Helper()
	rec := p.bearer(http.MethodGet, path, key, "")
	require.Equal(t, http.StatusOK, rec.Code, "GET %s: %s", path, rec.Body.String())
	var page struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &page))
	ids := make([]string, 0, len(page.Data))
	for _, row := range page.Data {
		ids = append(ids, row.ID)
	}
	return ids
}

// moveJob moves a job to environmentID with the project-wide key.
func (p boundProject) moveJob(t *testing.T, jobID, environmentID string) {
	t.Helper()
	p.send(t, http.MethodPatch, "/v2/jobs/"+jobID, p.project, map[string]any{"environment_id": environmentID}, http.StatusOK)
}

// TestRunsKeepTheirEnvironmentWhenTheJobMoves has aa create and trigger a job
// that the project-wide key then moves to bb. The run stays aa's: aa reads and
// cancels it, bb does not find it, and only a key that reaches both environments
// replays it.
func TestRunsKeepTheirEnvironmentWhenTheJobMoves(t *testing.T) {
	ctx := context.Background()
	p := newBoundProject(t, "moved-job")

	jobID := p.send(t, http.MethodPost, "/v2/jobs", p.aa, map[string]any{
		"project_id": p.id, "environment_id": p.aaID, "name": "mover", "slug": "mover",
		"endpoint_url": "https://example.com/run", "dedup_window_secs": 3600,
	}, http.StatusCreated)
	trigger := func(key string, payload map[string]any) string {
		return p.send(t, http.MethodPost, "/v2/jobs/"+jobID+"/trigger", key, map[string]any{"payload": payload}, http.StatusCreated)
	}
	secret := map[string]any{"owner": "aa"}
	runID := trigger(p.aa, secret)
	deadID := trigger(p.aa, map[string]any{"n": 1})
	canceledOne := trigger(p.aa, map[string]any{"n": 2})
	canceledBulk := trigger(p.aa, map[string]any{"n": 3})
	canceledByJob := trigger(p.aa, map[string]any{"n": 4})

	p.moveJob(t, jobID, p.bbID)
	// A run triggered after the move belongs to bb.
	bbRun := trigger(p.bb, map[string]any{"n": 5})

	from := url.QueryEscape(time.Now().Add(-time.Hour).UTC().Format(time.RFC3339))
	to := url.QueryEscape(time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	export := "/v2/runs/export?format=json&from=" + from + "&to=" + to

	t.Run("DBG-034 ACC-163 the environment a run was created in still reads it, the one its job moved to does not", func(t *testing.T) {
		for _, path := range []string{"", "/debug-bundle", "/events", "/lineage"} {
			p.send(t, http.MethodGet, "/v2/runs/"+runID+path, p.aa, nil, http.StatusOK)
			p.send(t, http.MethodGet, "/v2/runs/"+runID+path, p.bb, nil, http.StatusNotFound)
		}
		assert.Contains(t, p.ids(t, "/v2/runs", p.aa), runID)
		assert.Equal(t, []string{bbRun}, p.ids(t, "/v2/runs", p.bb))
		assert.Equal(t, []string{bbRun}, p.ids(t, "/v2/runs?target_id="+jobID, p.bb))

		exported := p.bearer(http.MethodGet, export, p.aa, "")
		require.Equal(t, http.StatusOK, exported.Code, exported.Body.String())
		assert.Contains(t, exported.Body.String(), runID)
		other := p.bearer(http.MethodGet, export, p.bb, "")
		require.Equal(t, http.StatusOK, other.Code, other.Body.String())
		assert.NotContains(t, other.Body.String(), runID)
	})

	t.Run("ACC-167 a trigger is not answered with a run of the environment the job left", func(t *testing.T) {
		replacement := trigger(p.bb, secret)
		assert.NotEqual(t, runID, replacement)
		assert.Equal(t, 1, p.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND environment_id = $2`, replacement, p.bbID))

		dryRun := p.bearer(http.MethodPost, "/v2/jobs/"+jobID+"/trigger", p.bb, `{"payload":{"n":1},"dry_run":true}`)
		require.Equal(t, http.StatusOK, dryRun.Code, dryRun.Body.String())
		assert.NotContains(t, dryRun.Body.String(), deadID)
	})

	t.Run("ACC-165 a cancel follows the run's environment", func(t *testing.T) {
		p.send(t, http.MethodPost, "/v2/runs/"+canceledOne+"/cancel", p.bb, nil, http.StatusNotFound)
		refused := p.bearer(http.MethodPost, "/v2/runs/bulk-cancel", p.bb, `{"run_ids":["`+canceledBulk+`"]}`)
		require.Equal(t, http.StatusOK, refused.Code, refused.Body.String())
		assert.Contains(t, refused.Body.String(), "run not found")
		assert.Equal(t, 0, p.count(t, `SELECT count(*) FROM runs WHERE id = ANY($1::uuid[]) AND state = 'canceled'`, []string{canceledOne, canceledBulk}))

		p.send(t, http.MethodPost, "/v2/runs/"+canceledOne+"/cancel", p.aa, nil, http.StatusOK)
		p.send(t, http.MethodPost, "/v2/runs/bulk-cancel", p.aa, map[string]any{"run_ids": []string{canceledBulk}}, http.StatusOK)

		// The job is bb's now, and aa may still cancel by it the runs it left in aa.
		before := p.count(t, `SELECT count(*) FROM runs WHERE environment_id = $1 AND state = 'canceled'`, p.bbID)
		p.send(t, http.MethodPost, "/v2/runs/bulk-cancel", p.aa, map[string]any{"filter": map[string]any{"job_id": jobID}}, http.StatusOK)
		assert.Equal(t, 3, p.count(t, `SELECT count(*) FROM runs WHERE id = ANY($1::uuid[]) AND state = 'canceled'`,
			[]string{canceledOne, canceledBulk, canceledByJob}))
		assert.Equal(t, before, p.count(t, `SELECT count(*) FROM runs WHERE environment_id = $1 AND state = 'canceled'`, p.bbID),
			"a bulk cancel by aa must leave the runs of bb")
	})

	// A child and a continuation of the aa run that are in bb, and a dead letter
	// and a webhook delivery of aa.
	_, err := p.db.Pool.Exec(ctx, `UPDATE runs SET parent_run_id = $1, continued_from_run_id = $1, lineage_depth = 1 WHERE id = $2`, runID, bbRun)
	require.NoError(t, err)
	_, err = p.db.Pool.Exec(ctx, `UPDATE runs SET state = 'dead_letter', failure_reason = 'job_error', finished_at = now() WHERE id = $1`, deadID)
	require.NoError(t, err)
	delivery := &domain.WebhookDelivery{
		RunID: runID, JobID: jobID, ProjectID: p.id, WebhookURL: "https://example.com/hook",
		Status: domain.WebhookStatusFailed, MaxAttempts: 3,
	}
	require.NoError(t, p.admin.CreateWebhookDelivery(ctx, delivery))
	_, err = p.db.Pool.Exec(ctx, `UPDATE webhook_deliveries SET environment_id = $1 WHERE id = $2`, p.aaID, delivery.ID)
	require.NoError(t, err)

	t.Run("ACC-166 child, lineage, dead letter and delivery lists show each row to its own environment", func(t *testing.T) {
		assert.Empty(t, p.ids(t, "/v2/runs?parent_run_id="+runID, p.aa))
		assert.Equal(t, []string{runID}, p.ids(t, "/v2/runs/"+runID+"/lineage", p.aa))
		assert.Equal(t, []string{bbRun}, p.ids(t, "/v2/runs/"+bbRun+"/lineage", p.bb))
		assert.Equal(t, []string{bbRun}, p.ids(t, "/v2/runs?parent_run_id="+runID, p.project))
		assert.Equal(t, []string{runID, bbRun}, p.ids(t, "/v2/runs/"+runID+"/lineage", p.project))

		assert.Equal(t, []string{deadID}, p.ids(t, "/v2/dead-letters", p.aa))
		assert.Empty(t, p.ids(t, "/v2/dead-letters", p.bb))

		assert.Equal(t, []string{delivery.ID}, p.ids(t, "/v2/webhook-deliveries", p.aa))
		assert.Empty(t, p.ids(t, "/v2/webhook-deliveries", p.bb))
		p.send(t, http.MethodPost, "/v2/webhook-deliveries/"+delivery.ID+"/replay", p.bb, nil, http.StatusNotFound)
		p.send(t, http.MethodPost, "/v2/webhook-deliveries/"+delivery.ID+"/replay", p.aa, nil, http.StatusCreated)
	})

	t.Run("ACC-164 a replay needs both the run's environment and the job's", func(t *testing.T) {
		fromStart := map[string]any{"from": "start"}
		replays := func() int {
			return p.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id = ANY($1::uuid[])`, []string{canceledOne, deadID})
		}
		for _, key := range []string{p.aa, p.bb} {
			// aa sees the run and not the job; bb sees the job and not the run.
			want := http.StatusForbidden
			if key == p.bb {
				want = http.StatusNotFound
			}
			p.send(t, http.MethodPost, "/v2/runs/"+canceledOne+"/replay", key, fromStart, want)
			p.send(t, http.MethodPost, "/v2/runs/"+deadID+"/replay", key, fromStart, want)

			bulk := p.bearer(http.MethodPost, "/v2/runs/bulk-replay", key, `{"run_ids":["`+canceledOne+`","`+deadID+`"],"from":"start"}`)
			require.Equal(t, http.StatusOK, bulk.Code, bulk.Body.String())
			assert.Contains(t, bulk.Body.String(), `"replayed":0`)
			assert.Contains(t, bulk.Body.String(), `"failed":2`)
		}
		assert.Equal(t, 0, replays(), "no bound key may have replayed either run")

		replayed := p.send(t, http.MethodPost, "/v2/runs/"+canceledOne+"/replay", p.project, fromStart, http.StatusCreated)
		assert.Equal(t, 1, p.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND environment_id = $2`, replayed, p.bbID),
			"a replay is created in the job's environment")
		p.send(t, http.MethodPost, "/v2/runs/"+deadID+"/replay", p.project, fromStart, http.StatusCreated)
		assert.Equal(t, 2, replays())
	})
}

// An action that runs an old run again uses the job as it is now. After the job
// moves from aa to bb, aa sees the run and is refused with 403, bb does not find
// it, and a project-wide key acts on it. aa still acts on a run whose job stayed.
func TestActionsOnARunAfterItsJobMoved(t *testing.T) {
	ctx := context.Background()
	p := newBoundProject(t, "acted-on")

	job := func(slug string) string {
		return p.send(t, http.MethodPost, "/v2/jobs", p.aa, map[string]any{
			"project_id": p.id, "environment_id": p.aaID, "name": slug, "slug": slug, "endpoint_url": "https://example.com/run",
		}, http.StatusCreated)
	}
	moves, stays := job("moves"), job("stays")
	// run triggers a run of the job and puts it in state.
	run := func(jobID string, state domain.RunStateName) string {
		body := map[string]any{"payload": map[string]any{"owner": "aa"}}
		if state == domain.RunStateScheduled {
			body["scheduled_at"] = time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		}
		id := p.send(t, http.MethodPost, "/v2/jobs/"+jobID+"/trigger", p.aa, body, http.StatusCreated)
		_, err := p.db.Pool.Exec(ctx, `UPDATE runs SET state = $1 WHERE id = $2`, state, id)
		require.NoError(t, err)
		return id
	}
	// row is what an action on the run would change.
	row := func(t *testing.T, id string) string {
		t.Helper()
		var got string
		require.NoError(t, p.db.Pool.QueryRow(ctx,
			`SELECT concat_ws(' ', state, scheduled_at, payload::text) FROM runs WHERE id = $1`, id).Scan(&got))
		return got
	}

	later := map[string]any{"scheduled_at": time.Now().Add(2 * time.Hour).UTC().Format(time.RFC3339), "payload": map[string]any{"owner": "other"}}
	actions := []struct {
		name, action string
		state        domain.RunStateName
		body         any
		moved, kept  string
	}{
		{name: "ACC-169 a reschedule needs the environment of the job as it is now", action: "reschedule", state: domain.RunStateScheduled, body: later},
		{name: "ACC-170 ACC-171 a resume needs the environment of the job as it is now", action: "resume", state: domain.RunStatePaused},
	}
	for i := range actions {
		actions[i].moved, actions[i].kept = run(moves, actions[i].state), run(stays, actions[i].state)
	}
	wait := func(jobID string) (runID, eventKey string) {
		runID = run(jobID, domain.RunStateWaiting)
		eventKey = "wait:" + runID
		require.NoError(t, p.admin.CreateEventTrigger(ctx, &domain.EventTrigger{
			ID: uuid.Must(uuid.NewV7()).String(), EventKey: eventKey, ProjectID: p.id, EnvironmentID: p.aaID,
			SourceType: domain.EventSourceJobRun, JobRunID: runID, Status: domain.EventTriggerStatusWaiting,
			TimeoutSecs: 300, RequestedAt: time.Now(), ExpiresAt: time.Now().Add(5 * time.Minute),
		}))
		return runID, eventKey
	}
	movedWaiting, movedKey := wait(moves)
	keptWaiting, _ := wait(stays)
	p.send(t, http.MethodPost, "/v2/event-sources", p.project, map[string]any{"project_id": p.id, "name": "wakes"}, http.StatusCreated)

	p.moveJob(t, moves, p.bbID)

	for _, a := range actions {
		t.Run(a.name, func(t *testing.T) {
			path := func(runID string) string { return "/v2/runs/" + runID + "/" + a.action }
			before := row(t, a.moved)
			p.send(t, http.MethodPost, path(a.moved), p.bb, a.body, http.StatusNotFound)
			p.send(t, http.MethodPost, path(a.moved), p.aa, a.body, http.StatusForbidden)
			assert.Equal(t, before, row(t, a.moved), "a refused action must change nothing")

			p.send(t, http.MethodPost, path(a.kept), p.aa, a.body, http.StatusOK)
			p.send(t, http.MethodPost, path(a.moved), p.project, a.body, http.StatusOK)
			assert.NotEqual(t, before, row(t, a.moved))
		})
	}

	t.Run("ACC-172 an event that wakes a run needs the environment of its job as it is now", func(t *testing.T) {
		state := func(runID string) int {
			return p.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'waiting'`, runID)
		}
		body := map[string]any{"key": movedKey, "payload": map[string]any{"ok": true}}
		prefixed := map[string]any{"key_prefix": "wait:", "payload": map[string]any{"ok": true}}
		deliver := (&spawnFixture{db: p.db, q: p.admin}).deliver
		p.send(t, http.MethodPost, "/v2/events", p.bb, body, http.StatusCreated)
		p.send(t, http.MethodPost, "/v2/events", p.aa, body, http.StatusCreated)
		p.send(t, http.MethodPost, "/v2/events", p.aa, map[string]any{
			"source": "wakes", "project_id": p.id, "key": movedKey, "payload": map[string]any{"ok": true},
		}, http.StatusCreated)
		deliver(t)
		assert.Equal(t, 1, state(movedWaiting), "an event of one environment must leave the run waiting")

		// By prefix aa wakes only the run whose job stayed.
		p.send(t, http.MethodPost, "/v2/events", p.aa, prefixed, http.StatusCreated)
		deliver(t)
		assert.Equal(t, 0, state(keptWaiting))
		assert.Equal(t, 1, state(movedWaiting))

		p.send(t, http.MethodPost, "/v2/events", p.project, body, http.StatusCreated)
		deliver(t)
		assert.Equal(t, 0, state(movedWaiting))
	})
}
