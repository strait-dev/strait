//go:build integration

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func newAppProject(t *testing.T, api appRoleAPI, name string) string {
	t.Helper()
	projectID := testutil.ID(name)
	require.NoError(t, api.admin.CreateProject(context.Background(),
		&domain.Project{ID: projectID, OrgID: "org-" + name, Name: name}))
	return projectID
}

// slowInsert makes every insert of table that matches when take pause.
func (a appRoleAPI) slowInsert(t *testing.T, table, when string, pause time.Duration) {
	t.Helper()
	ctx := context.Background()
	_, err := a.db.Pool.Exec(ctx, fmt.Sprintf(`
		CREATE FUNCTION pause_insert() RETURNS trigger LANGUAGE plpgsql
		AS 'BEGIN PERFORM pg_sleep(%f); RETURN NEW; END';
		CREATE TRIGGER pause_insert BEFORE INSERT ON %s FOR EACH ROW %s EXECUTE FUNCTION pause_insert()`,
		pause.Seconds(), table, when))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := a.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS pause_insert() CASCADE`)
		require.NoError(t, err)
	})
}

func (a appRoleAPI) batch(projectID string, items ...string) *httptest.ResponseRecorder {
	return a.internal(http.MethodPost, "/v1/jobs/batch", projectID, `{"jobs":[`+strings.Join(items, ",")+`]}`)
}

func TestBatchCreatesOfOtherSlugsDoNotWait(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "batch-disjoint")
	api.slowInsert(t, "jobs", `WHEN (NEW.slug LIKE 'slow-%')`, 2*time.Second)

	var slow, fast *httptest.ResponseRecorder
	var fastTook time.Duration
	wg := tasks.New(t)
	wg.Go(func() { slow = api.batch(projectID, batchJobItem(projectID, "slow-a")) })
	wg.Go(func() {
		assert.Eventually(t, func() bool {
			return api.count(t, `SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep'`) > 0
		}, 5*time.Second, 10*time.Millisecond)
		started := time.Now()
		fast = api.batch(projectID, batchJobItem(projectID, "fast-a"))
		fastTook = time.Since(started)
	})
	wg.Wait()

	t.Run("REST-274 a batch of other slugs does not wait for a batch in flight", func(t *testing.T) {
		require.Equal(t, http.StatusCreated, slow.Code, slow.Body.String())
		require.Equal(t, http.StatusCreated, fast.Code, fast.Body.String())
		assert.Less(t, fastTook, time.Second)
	})
}

func TestBatchServerFaults(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "batch-faults")
	_, err := api.db.Pool.Exec(ctx, `
		CREATE FUNCTION fail_insert() RETURNS trigger LANGUAGE plpgsql
		AS 'BEGIN
			IF NEW.slug LIKE ''locked-%'' THEN RAISE EXCEPTION USING ERRCODE = ''55P03''; END IF;
			IF NEW.slug LIKE ''broken-%'' THEN RAISE EXCEPTION USING ERRCODE = ''XX000''; END IF;
			RETURN NEW;
		END';
		CREATE TRIGGER fail_insert BEFORE INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION fail_insert()`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := api.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS fail_insert() CASCADE`)
		require.NoError(t, err)
	})
	require.Equal(t, http.StatusCreated, api.batch(projectID, batchJobItem(projectID, "taken")).Code)

	t.Run("REST-275 a lock timeout asks for a retry", func(t *testing.T) {
		rec := api.batch(projectID, batchJobItem(projectID, "locked-a"), batchJobItem(projectID, "beside-lock"))
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		resp := decodeBatch(t, rec)
		require.Len(t, resp.Errors, 1)
		assert.Regexp(t, `^the request conflicted with a concurrent write; retry it \(request id .+\)$`, resp.Errors[0].Message)
	})

	t.Run("REST-275 a single create that times out on a lock answers 503", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/jobs", projectID, batchJobItem(projectID, "locked-b"))
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	})

	t.Run("REST-276 a batch the server failed entirely answers 503", func(t *testing.T) {
		rec := api.batch(projectID, batchJobItem(projectID, "broken-a"), batchJobItem(projectID, "locked-c"))
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
		assert.Len(t, decodeBatch(t, rec).Errors, 2)
	})

	t.Run("REST-276 a batch with one refused item among server failures answers 400", func(t *testing.T) {
		rec := api.batch(projectID, batchJobItem(projectID, "broken-b"), batchJobItem(projectID, "taken"))
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	})
}

func TestBatchWithoutAProjectIsAuditedPerProject(t *testing.T) {
	api := newAppRoleAPI(t)
	first := newAppProject(t, api, "batch-audit-one")
	second := newAppProject(t, api, "batch-audit-two")

	rec := api.batch("", batchJobItem(first, "a"), batchJobItem(second, "b"))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

	t.Run("REST-277 each project of the batch has its own audit entry", func(t *testing.T) {
		for _, projectID := range []string{first, second} {
			require.Eventually(t, func() bool {
				return api.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND action = $2`,
					projectID, domain.AuditActionJobBatchCreated) == 1
			}, 10*time.Second, 50*time.Millisecond, projectID)
		}
		assert.Zero(t, api.count(t, `SELECT count(*) FROM record_entries WHERE action = $1 AND project_id <> ALL($2::uuid[])`,
			domain.AuditActionJobBatchCreated, []string{first, second}))
	})
}

// TestBulkPipelineReplaysInOppositeOrders sends two bulk replays over the same
// capped pipelines at once. Each replay holds the run limit lock of a pipeline
// until the request commits.
func TestBulkPipelineReplaysInOppositeOrders(t *testing.T) {
	api := newDispatchAPI(t)
	projectID := newAppProject(t, api, "replay-order")
	job := testutil.MustCreateJob(t, context.Background(), api.admin, &testutil.JobOpts{ProjectID: &projectID})

	const pipelines = 4
	var first, second []string
	for i := range pipelines {
		slug := fmt.Sprintf("capped-%d", i)
		rec := api.internal(http.MethodPost, "/v1/pipelines", projectID, `{"project_id":"`+projectID+
			`","name":"`+slug+`","slug":"`+slug+`","max_concurrent_runs":100,"steps":[{"step_ref":"work","step_type":"job","job_id":"`+job.ID+`"}]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		pipelineID := jsonField(t, rec.Body.String(), "id")
		for _, list := range []*[]string{&first, &second} {
			rec = api.internal(http.MethodPost, "/v1/pipelines/"+pipelineID+"/trigger", projectID, `{"project_id":"`+projectID+`"}`)
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			runID := jsonField(t, rec.Body.String(), "id")
			require.Equal(t, http.StatusOK, api.internal(http.MethodDelete, "/v1/pipeline-runs/"+runID, projectID, "").Code)
			*list = append(*list, runID)
		}
	}
	slices.Reverse(second)
	api.slowInsert(t, "runs", `WHEN (NEW.kind = 'pipeline')`, 50*time.Millisecond)

	logs := captureRunsLogs(t)
	answers := make([]bulkReplayAnswer, 2)
	wg := tasks.New(t)
	for i, ids := range [][]string{first, second} {
		wg.Go(func() {
			answers[i] = api.replay(t, "/v1/pipeline-runs/bulk-replay", projectID, "pipeline_run_ids", ids...)
		})
	}
	wg.Wait()

	t.Run("REST-278 bulk replays in opposite orders do not deadlock", func(t *testing.T) {
		for i, ids := range [][]string{first, second} {
			assert.Equal(t, pipelines, answers[i].Replayed)
			for j, result := range answers[i].Results {
				assert.Equal(t, ids[j], result.OriginalRunID, "results keep the order of the request")
			}
		}
		assert.NotContains(t, logs.String(), "40P01")
	})
}

func TestBulkDeadLetterReplayKeepsTheItemsThatReplay(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID := newAppProject(t, api, "dlq-savepoint")
	broken := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	healthy := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	dead := domain.RunStateDeadLetter
	brokenRun := testutil.MustCreateRun(t, ctx, api.admin, broken, &testutil.RunOpts{Status: &dead})
	healthyRun := testutil.MustCreateRun(t, ctx, api.admin, healthy, &testutil.RunOpts{Status: &dead})
	api.refuseRunsOf(t, broken.ID, "check_violation")

	t.Run("REST-279 a dead letter that cannot be replayed leaves the others", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/runs/bulk-dlq-replay", projectID,
			`{"run_ids":["`+brokenRun.ID+`","`+healthyRun.ID+`"]}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var answer struct {
			Count   int      `json:"count"`
			Skipped []string `json:"skipped"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
		assert.Equal(t, 1, answer.Count)
		assert.Equal(t, []string{brokenRun.ID}, answer.Skipped)
		assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id = $1`, healthyRun.ID))
	})
}

// TestIDsAreReadTheSameInEverySpelling pins that an id written in upper case, in
// braces or as a urn in a body or a query names what the canonical id names.
func TestIDsAreReadTheSameInEverySpelling(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID := newAppProject(t, api, "id-spellings")
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	other := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	upper := strings.ToUpper
	urn := func(id string) string { return "urn:uuid:" + id }

	t.Run("REST-280 a job cannot depend on itself in another spelling", func(t *testing.T) {
		for _, spelled := range []string{upper(job.ID), urn(job.ID), "{" + job.ID + "}"} {
			rec := api.internal(http.MethodPost, "/v1/jobs/"+job.ID+"/dependencies", projectID, `{"depends_on_job_id":"`+spelled+`"}`)
			assert.Equal(t, http.StatusBadRequest, rec.Code, spelled+" "+rec.Body.String())
			assert.Contains(t, rec.Body.String(), "cannot depend on itself")
		}
		assert.Zero(t, api.count(t, `SELECT count(*) FROM job_dependencies WHERE job_id = $1`, job.ID))
	})

	t.Run("REST-281 bulk cancel finds a run in any spelling", func(t *testing.T) {
		queued := domain.RunStateQueued
		first := testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &queued})
		second := testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &queued})

		rec := api.internal(http.MethodPost, "/v1/runs/bulk-cancel", projectID,
			`{"run_ids":["`+upper(first.ID)+`","`+urn(second.ID)+`"]}`)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.NotContains(t, rec.Body.String(), "not found")
		assert.Equal(t, 2, api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'canceled'`, job.ID))
	})

	t.Run("REST-282 a resource policy keeps the canonical resource id", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/resource-policies", projectID, `{"project_id":"`+projectID+
			`","resource_type":"job","resource_id":"`+upper(job.ID)+`","user_id":"user-1","actions":["jobs:read"]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.Equal(t, job.ID, jsonField(t, rec.Body.String(), "resource_id"))

		rec = api.internal(http.MethodGet, "/v1/resource-policies?resource_type=job&resource_id="+upper(job.ID), projectID, "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), job.ID)
	})

	t.Run("REST-283 a secret list reads an environment id in any spelling", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/environments", projectID, `{"project_id":"`+projectID+`","name":"Staging","slug":"staging"}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		envID := jsonField(t, rec.Body.String(), "id")

		for _, spelled := range []string{upper(envID), urn(envID)} {
			rec = api.internal(http.MethodGet, "/v1/secrets?environment="+spelled, projectID, "")
			assert.Equal(t, http.StatusOK, rec.Code, spelled+" "+rec.Body.String())
		}
	})

	t.Run("REST-284 a list of urn ids is read", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/jobs/batch-disable", projectID, `{"ids":["`+urn(other.ID)+`"]}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), `"updated":1`)
	})
}

// TestJSONPostgresCannotStoreIsRefused sends numbers and escapes that are JSON
// but that jsonb cannot hold.
func TestJSONPostgresCannotStoreIsRefused(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID := newAppProject(t, api, "unstorable-json")
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	api.subscribedSource(t, projectID, "unstorable", jobTarget(job.ID))
	leaks := func(t *testing.T, body string) {
		t.Helper()
		for _, leak := range []string{"SQLSTATE", "ERROR:", "invalid input syntax", "overflows"} {
			assert.NotContains(t, body, leak)
		}
	}

	for _, value := range []string{`{"n":1e1000000}`, `{"s":"\ud800"}`, `{"s":"\udc00x"}`} {
		// Go reads a lone surrogate as the replacement character, so a trigger,
		// which writes the payload out again, can store it.
		t.Run("TRIG-100 a trigger with "+value+" is never a server fault", func(t *testing.T) {
			rec := api.internal(http.MethodPost, "/v1/jobs/"+job.ID+"/trigger", projectID, `{"payload":`+value+`}`)
			assert.Contains(t, []int{http.StatusCreated, http.StatusBadRequest}, rec.Code, rec.Body.String())
			leaks(t, rec.Body.String())
		})

		t.Run("EVT-285 a dispatch with "+value+" is refused", func(t *testing.T) {
			rec := api.internal(http.MethodPost, "/v1/events/dispatch", projectID, `{"project_id":"`+projectID+`","source":"unstorable","payload":`+value+`}`)
			assert.GreaterOrEqual(t, rec.Code, 400, rec.Body.String())
			assert.Less(t, rec.Code, 500, rec.Body.String())
			leaks(t, rec.Body.String())
		})

		t.Run("REST-285 a batch item whose payload_schema holds "+value+" says why", func(t *testing.T) {
			bad := strings.TrimSuffix(batchJobItem(projectID, "unstorable"), "}") + `,"payload_schema":{"const":` + value + `}}`
			rec := api.batch(projectID, bad)
			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), "internal error")
			leaks(t, rec.Body.String())
		})
	}
}

func TestPipelineCannotBeItsOwnSubPipeline(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID := newAppProject(t, api, "self-sub")
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	step := `{"step_ref":"work","step_type":"job","job_id":"` + job.ID + `"}`
	rec := api.internal(http.MethodPost, "/v1/pipelines", projectID,
		`{"project_id":"`+projectID+`","name":"self","slug":"self","steps":[`+step+`]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	pipelineID := jsonField(t, rec.Body.String(), "id")

	for _, spelled := range []string{pipelineID, strings.ToUpper(pipelineID)} {
		t.Run("REST-286 a step cannot run its own pipeline as "+spelled, func(t *testing.T) {
			rec := api.internal(http.MethodPatch, "/v1/pipelines/"+pipelineID, projectID,
				`{"steps":[`+step+`,{"step_ref":"again","step_type":"sub_pipeline","sub_pipeline_id":"`+spelled+`"}]}`)
			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), "cannot run its own pipeline")
		})
	}
}

// TestCloneStoresLikeCreate pins that a cloned job is stored the way a created
// one is: the caches hear of it and a taken slug reads the same.
func TestCloneStoresLikeCreate(t *testing.T) {
	api := newAppRoleAPI(t)
	exporter := clickhouse.NewExporter(&clickhouse.Client{}, clickhouse.ExporterConfig{
		Enabled: true, BatchSize: 100, FlushInterval: time.Hour,
	}, nil)
	scoped := appRoleScopedPool(t, api.db)
	srv := NewServer(ServerDeps{
		Config:     &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:      store.NewWithContextRouting(scoped),
		Queue:      newTriggerLimitPgQueQueue(t, api.db),
		TxPool:     scoped,
		Encryptor:  roundTripEncryptor{},
		CHExporter: exporter,
	})
	closeOnCleanup(t, srv)
	api.srv = srv
	projectID := newAppProject(t, api, "clone-parity")

	rec := api.internal(http.MethodPost, "/v1/jobs", projectID, batchJobItem(projectID, "source"))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	sourceID := jsonField(t, rec.Body.String(), "id")
	taken := api.internal(http.MethodPost, "/v1/jobs", projectID, batchJobItem(projectID, "source"))
	require.Equal(t, http.StatusConflict, taken.Code, taken.Body.String())

	t.Run("REST-289 the analytics export hears of a clone", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/jobs/"+sourceID+"/clone", projectID, `{"name":"copy","slug":"copy"}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		cloneID := jsonField(t, rec.Body.String(), "id")
		assert.Contains(t, exporter.PendingSnapshot(),
			any(clickhouse.JobMetadataRecord{JobID: cloneID, ProjectID: projectID, Slug: "copy"}))
	})

	t.Run("REST-289 a clone to a taken slug is refused as a create is", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/jobs/"+sourceID+"/clone", projectID, `{"name":"copy","slug":"source"}`)
		require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
		var created, cloned struct {
			Error APIError `json:"error"`
		}
		require.NoError(t, json.Unmarshal(taken.Body.Bytes(), &created))
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &cloned))
		assert.Equal(t, created.Error.Message, cloned.Error.Message)
	})
}

// TestStepActionRefusalsOfTheEngine drives the real engine into each refusal.
func TestStepActionRefusalsOfTheEngine(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)
	projectID := newAppProject(t, api, "step-refusals")
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	rec := api.internal(http.MethodPost, "/v1/pipelines", projectID, `{"project_id":"`+projectID+
		`","name":"refusals","slug":"refusals","steps":[{"step_ref":"work","step_type":"job","job_id":"`+job.ID+`"}]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	pipelineID := jsonField(t, rec.Body.String(), "id")
	rec = api.internal(http.MethodPost, "/v1/pipelines/"+pipelineID+"/trigger", projectID, `{"project_id":"`+projectID+`"}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	runID := jsonField(t, rec.Body.String(), "id")

	for _, tt := range []struct{ name, path, message string }{
		{"DUR-343 skip of a running step", "work/skip", "cannot skip step in running status"},
		{"DUR-343 force-complete of a running step", "work/force-complete", "cannot force-complete step in running status"},
		{"DUR-343 skip of a step that is not there", "absent/skip", "step run not found for absent"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rec := api.internal(http.MethodPost, "/v1/pipeline-runs/"+runID+"/steps/"+tt.path, projectID, `{}`)
			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), tt.message)
		})
	}
}

func TestPipelineTriggerInAProjectThatDoesNotExist(t *testing.T) {
	api := newDispatchAPI(t)
	projectID := testutil.ID("no-such-project")
	job := testutil.MustCreateJob(t, context.Background(), api.admin, &testutil.JobOpts{ProjectID: &projectID})
	rec := api.internal(http.MethodPost, "/v1/pipelines", projectID, `{"project_id":"`+projectID+
		`","name":"orphan","slug":"orphan","steps":[{"step_ref":"work","step_type":"job","job_id":"`+job.ID+`"}]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	pipelineID := jsonField(t, rec.Body.String(), "id")

	t.Run("REST-293 the trigger is refused, not a server error", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/pipelines/"+pipelineID+"/trigger", projectID, `{"project_id":"`+projectID+`"}`)
		assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "project not found or not active")
	})
}
