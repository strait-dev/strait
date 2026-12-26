//go:build integration

package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// bundleReader reads debug bundles of a project that holds a row of everything.
type bundleReader struct {
	*hiddenRuns
	key    http.Header
	job    *domain.Job
	sealer store.ValueSealer
}

func newBundleReader(t *testing.T) *bundleReader {
	t.Helper()
	b := &bundleReader{hiddenRuns: &hiddenRuns{tenancySweep: newTenancySweep(t)}}
	b.key = http.Header{}
	b.key.Set("Authorization", "Bearer "+b.tenancySweep.key)
	keys, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("debug-bundle-parts-key-000000000"))
	require.NoError(t, err)
	served, ok := b.api.srv.store.(*store.Queries)
	require.True(t, ok)
	b.sealer = projects.NewStoreSealer(projects.NewSealer(keys))
	served.SetSealer(b.sealer)
	b.api.admin.SetSealer(b.sealer)
	// The sweep stores values that were never sealed, and a bundle is refused over one it cannot open.
	b.exec(t, `DELETE FROM secrets WHERE project_id = $1`, b.mine)
	b.exec(t, `DELETE FROM connections WHERE project_id = $1`, b.mine)
	b.job = testutil.MustCreateJob(t, context.Background(), b.api.admin, &testutil.JobOpts{ProjectID: &b.mine})
	return b
}

func (b *bundleReader) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := b.api.db.Pool.Exec(context.Background(), query, args...)
	require.NoError(t, err, query)
}

func (b *bundleReader) get(caller http.Header, runID string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v2/runs/"+publicid.Encode(domain.IDPrefixRun, runID)+"/debug-bundle", http.NoBody)
	req.Header = caller.Clone()
	rec := httptest.NewRecorder()
	b.api.srv.ServeHTTP(rec, req)
	return rec
}

func (b *bundleReader) bundle(t *testing.T, runID string) (domain.DebugBundle, string) {
	t.Helper()
	rec := b.get(b.key, runID)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, rec.Header().Get("Content-Length"), fmt.Sprint(rec.Body.Len()))
	assert.Empty(t, publicidtest.Bare(rec.Body.Bytes()), "REST-029 a bundle holds no bare UUID")
	stored := publicidtest.Stored(rec.Body.Bytes())
	var bundle domain.DebugBundle
	decoder := json.NewDecoder(bytes.NewReader(stored))
	decoder.DisallowUnknownFields()
	require.NoError(t, decoder.Decode(&bundle))
	// DBG-043: every bundle has the shape that the document gives it.
	assert.Equal(t, domain.DebugBundleSchemaVersion, bundle.SchemaVersion)
	var answer any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
	assertFitsSchema(t, b.schemas(t), map[string]any{"$ref": "#/components/schemas/DebugBundle"}, answer, "bundle")
	return bundle, string(stored)
}

func (b *bundleReader) schemas(t *testing.T) map[string]any {
	t.Helper()
	return mustBe[map[string]any](t, mustBe[map[string]any](t, wholeOpenAPI(t, b.api.srv)["components"])["schemas"])
}

// assertFitsSchema fails on a field of value that schema does not know and on a field it requires that is not there.
func assertFitsSchema(t *testing.T, schemas, schema map[string]any, value any, at string) {
	t.Helper()
	if ref, ok := schema["$ref"].(string); ok {
		schema = mustBe[map[string]any](t, schemas[strings.TrimPrefix(ref, "#/components/schemas/")])
	}
	switch value := value.(type) {
	case []any:
		items, _ := schema["items"].(map[string]any)
		for i, item := range value {
			assertFitsSchema(t, schemas, items, item, fmt.Sprintf("%s[%d]", at, i))
		}
	case map[string]any:
		fields, ok := schema["properties"].(map[string]any)
		if !ok {
			return // free JSON of the customer
		}
		required, _ := schema["required"].([]any)
		for _, name := range required {
			assert.Contains(t, value, name, at)
		}
		for name, field := range value {
			if assert.Contains(t, fields, name, at) {
				assertFitsSchema(t, schemas, mustBe[map[string]any](t, fields[name]), field, at+"."+name)
			}
		}
	}
}

// run creates a running run of the caller's own job.
func (b *bundleReader) run(t *testing.T, change func(*domain.JobRun)) *domain.JobRun {
	t.Helper()
	run := testutil.BuildRun(b.job, nil)
	run.Status = domain.RunStateRunning
	if change != nil {
		change(run)
	}
	require.NoError(t, b.api.admin.CreateRun(context.Background(), run))
	return run
}

func (b *bundleReader) sdk(t *testing.T, runID, path, body string) string {
	t.Helper()
	rec := httptest.NewRecorder()
	publicidtest.Customer(b.api.srv).ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/"+runID+path, runID, body))
	require.Contains(t, []int{http.StatusOK, http.StatusCreated}, rec.Code, rec.Body.String())
	return rec.Body.String()
}

func eventTypes(bundle domain.DebugBundle) []string {
	return lo.Map(bundle.Events, func(e domain.RunEvent, _ int) string { return string(e.Type) })
}

func TestDebugModeGatesResourceSamplesOnly(t *testing.T) {
	ctx := context.Background()
	b := newBundleReader(t)
	project := scopeOf(t, b.mine)
	const snapshot = `{"cpu_percent":1,"memory_mb":10,"memory_limit_mb":100}`
	report := func(runID string) (stored bool) {
		var answer SDKResourceSnapshotResponse
		require.NoError(t, json.Unmarshal([]byte(b.sdk(t, runID, "/resource-snapshots", snapshot)), &answer))
		assert.Equal(t, answer.Stored, answer.ID != "")
		b.sdk(t, runID, "/checkpoints", `{"state":{"step":1}}`)
		b.sdk(t, runID, "/events", `{"events":[{"message":"working"}]}`)
		return answer.Stored
	}

	t.Run("DBG-005 a run without debug mode stores its events and checkpoints and no resource sample", func(t *testing.T) {
		run := b.run(t, nil)
		assert.False(t, report(run.ID))
		bundle, body := b.bundle(t, run.ID)
		assert.Contains(t, eventTypes(bundle), "log")
		assert.Len(t, bundle.Checkpoints, 1)
		assert.Contains(t, body, `"resource_snapshots":[]`, "DBG-011, DBG-018: an empty list")
		assert.Empty(t, bundle.Notes)
	})

	t.Run("DBG-005 memory close to its limit is an event of the run with debug mode off too", func(t *testing.T) {
		run := b.run(t, nil)
		b.sdk(t, run.ID, "/resource-snapshots", `{"memory_mb":99,"memory_limit_mb":100}`)
		bundle, _ := b.bundle(t, run.ID)
		assert.Equal(t, []string{"resource.oom_risk"}, eventTypes(bundle))
		assert.Empty(t, bundle.ResourceSnapshots)
	})

	t.Run("DBG-004 turning debug mode off stops the samples and keeps the earlier ones and the checkpoints", func(t *testing.T) {
		run := b.run(t, func(r *domain.JobRun) { r.DebugMode = true })
		assert.True(t, report(run.ID))
		require.NoError(t, b.api.admin.UpdateRunDebugMode(ctx, project, run.ID, false))
		assert.False(t, report(run.ID))
		bundle, _ := b.bundle(t, run.ID)
		assert.Len(t, bundle.ResourceSnapshots, 1)
		assert.Len(t, bundle.Checkpoints, 2)
		assert.Empty(t, bundle.Notes, "the run had debug mode from its start")
	})

	t.Run("DBG-006 debug mode of a finished run can be turned on and the bundle says it was late", func(t *testing.T) {
		run := b.run(t, nil)
		report(run.ID)
		require.NoError(t, b.api.admin.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, map[string]any{"finished_at": time.Now()}))
		rec := b.read(b.key, http.MethodPatch, "/v2/runs/"+run.ID, `{"debug_mode":true}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		bundle, _ := b.bundle(t, run.ID)
		assert.Len(t, bundle.Checkpoints, 1, "what was stored is there")
		require.Len(t, bundle.Notes, 1)
		assert.Equal(t, domain.DebugNoteCaptureStartedLate, bundle.Notes[0].Code)
		require.NotNil(t, bundle.Notes[0].At)
		assert.WithinDuration(t, time.Now(), *bundle.Notes[0].At, time.Minute)
		assert.False(t, bundle.InProgress)
	})
}

// statementsOnRuns returns how often each statement was sent, without what a new connection of the
// pool sends and the key lookups, whose last use is stored on its own schedule.
func statementsOnRuns(counter *statementCounter) map[string]int {
	counter.mu.Lock()
	defer counter.mu.Unlock()
	return lo.PickBy(counter.text, func(sql string, _ int) bool {
		return !strings.Contains(sql, "SET ROLE") && !strings.Contains(sql, "api_keys") && !strings.Contains(sql, "app.platform_scope")
	})
}

func scopeOf(t *testing.T, projectID string) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	return scope
}

func TestDebugBundleOfJobRun(t *testing.T) {
	b := newBundleReader(t)

	t.Run("DBG-010 DBG-042 every part is in time order and a second read gives the same bundle", func(t *testing.T) {
		run := b.run(t, func(r *domain.JobRun) { r.Status = domain.RunStateCompleted; r.DebugMode = true })
		// Written newest first, and the last two at the same moment.
		for i, age := range []int{1, 1, 5, 9} {
			b.exec(t, `INSERT INTO run_events (run_id, type, message, created_at) VALUES ($1, 'log', $2, '2026-01-02'::timestamptz - make_interval(hours => $3))`, run.ID, fmt.Sprint(i), age)
			b.exec(t, `INSERT INTO run_outputs (run_id, output_key, value, created_at) VALUES ($1, $2, '1', '2026-01-02'::timestamptz - make_interval(hours => $3))`, run.ID, fmt.Sprint(i), age)
			b.exec(t, `INSERT INTO run_checkpoints (run_id, sequence, state, created_at) VALUES ($1, $2, '1', '2026-01-02'::timestamptz - make_interval(hours => $3))`, run.ID, 10-i, age)
			b.exec(t, `INSERT INTO run_resource_snapshots (run_id, memory_mb, created_at) VALUES ($1, $2, '2026-01-02'::timestamptz - make_interval(hours => $3))`, run.ID, i, age)
		}
		bundle, body := b.bundle(t, run.ID)
		assert.Equal(t, domain.RunKindJob, bundle.Kind)
		assert.IsNonDecreasing(t, lo.Map(bundle.Events, func(e domain.RunEvent, _ int) int64 { return e.CreatedAt.UnixMicro() }))
		assert.IsNonDecreasing(t, lo.Map(bundle.Outputs, func(o domain.RunOutput, _ int) int64 { return o.CreatedAt.UnixMicro() }))
		assert.IsNonDecreasing(t, lo.Map(bundle.Checkpoints, func(c domain.RunCheckpoint, _ int) int64 { return c.CreatedAt.UnixMicro() }))
		assert.IsNonDecreasing(t, lo.Map(bundle.ResourceSnapshots, func(s domain.RunResourceSnapshot, _ int) int64 { return s.CreatedAt.UnixMicro() }))
		assert.Len(t, bundle.ResourceSnapshots, 4)

		var before string
		require.NoError(t, b.api.db.Pool.QueryRow(context.Background(), `SELECT to_jsonb(r)::text FROM runs r WHERE id = $1`, run.ID).Scan(&before))
		again, repeated := b.bundle(t, run.ID)
		stamp := func(bundle domain.DebugBundle) string {
			text, err := json.Marshal(bundle.ReadAt)
			require.NoError(t, err)
			return string(text)
		}
		assert.Equal(t, strings.Replace(body, stamp(bundle), "", 1), strings.Replace(repeated, stamp(again), "", 1))
		var after string
		require.NoError(t, b.api.db.Pool.QueryRow(context.Background(), `SELECT to_jsonb(r)::text FROM runs r WHERE id = $1`, run.ID).Scan(&after))
		assert.Equal(t, before, after)
	})

	t.Run("DBG-012 the bundle of a running run is marked as in progress", func(t *testing.T) {
		run := b.run(t, nil)
		bundle, _ := b.bundle(t, run.ID)
		assert.True(t, bundle.InProgress)
		require.Len(t, bundle.Attempts, 1)
		assert.Empty(t, bundle.Attempts[0].Outcome)
		assert.WithinDuration(t, time.Now(), bundle.ReadAt, time.Minute)
	})

	t.Run("DBG-013 a dead letter says why it failed, with each attempt and no error text", func(t *testing.T) {
		const secretText = "customer Jane Doe was refused"
		run := b.run(t, func(r *domain.JobRun) {
			r.Status, r.Attempt, r.Error = domain.RunStateDeadLetter, 3, secretText
			r.FailureReason = domain.FailureReasonJobError
		})
		for attempt, outcome := range []string{"timed_out", "failed", "failed"} {
			b.exec(t, `INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, outcome, http_status, error, duration_ms, late_result, finished_at)
				VALUES ($1, $2, $3::int, $3::int, $4, 500, $5, 12, '{"Authorization":"late-secret"}', now())`, run.ID, b.mine, attempt+1, outcome, secretText)
		}
		bundle, body := b.bundle(t, run.ID)
		assert.Equal(t, domain.RunStateDeadLetter, bundle.Run.Status)
		assert.Equal(t, domain.FailureReasonJobError, bundle.Run.FailureReason)
		assert.Regexp(t, `^the job failed \(hmac-sha256:[0-9a-f]{64}\)$`, bundle.Run.Error)
		require.Len(t, bundle.Attempts, 3)
		assert.Equal(t, []int{1, 2, 3}, lo.Map(bundle.Attempts, func(a domain.RunAttempt, _ int) int { return a.Attempt }))
		assert.Regexp(t, `^the attempt ran out of time \(hmac-sha256:`, bundle.Attempts[0].Error)
		assert.Regexp(t, `^the attempt failed \(hmac-sha256:`, bundle.Attempts[2].Error)
		assert.Equal(t, 500, bundle.Attempts[2].HTTPStatus)
		assert.NotContains(t, body, "Jane")
		assert.NotContains(t, body, "late-secret")
		assert.False(t, bundle.InProgress)
	})
}

func TestDebugBundleCaps(t *testing.T) {
	ctx := context.Background()
	b := newBundleReader(t)

	t.Run("DBG-009 DBG-019 events stop at 10,000, the bundle says so and still has the end of the run", func(t *testing.T) {
		for _, c := range []struct{ events, leftOut int }{{9_999, 0}, {10_000, 0}, {10_001, 1}, {10_005, 5}} {
			run := b.run(t, nil)
			events := make([]*domain.RunEvent, c.events)
			for i := range events {
				events[i] = &domain.RunEvent{RunID: run.ID, Type: domain.EventLog, Level: "info", Message: fmt.Sprint(i)}
			}
			_, err := b.api.admin.InsertEventsForActiveRun(ctx, scopeOf(t, b.mine), run.ID, events, run.Attempt)
			require.NoError(t, err)
			require.NoError(t, b.api.admin.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, map[string]any{"finished_at": time.Now()}))

			bundle, _ := b.bundle(t, run.ID)
			types := lo.CountValues(eventTypes(bundle))
			assert.Equal(t, min(c.events, domain.DebugBundleEvents), types["log"])
			last := bundle.Events[len(bundle.Events)-1]
			assert.Equal(t, "run moved to completed", last.Message, "%d events", c.events)
			if c.leftOut == 0 {
				assert.Empty(t, bundle.Truncated, "%d events", c.events)
				continue
			}
			assert.Equal(t, 1, types["timeline_truncated"])
			assert.Equal(t, []domain.DebugTruncation{{Part: "events", LeftOut: c.leftOut, Reason: domain.DebugTruncatedTimelineFull}}, bundle.Truncated)
		}
	})

	insert := map[string]string{
		"checkpoints":        `INSERT INTO run_checkpoints (run_id, sequence, state, created_at) SELECT $1, n, to_jsonb(n), now() + n * interval '1 ms' FROM generate_series(1, $2::int) n`,
		"outputs":            `INSERT INTO run_outputs (run_id, output_key, value, created_at) SELECT $1, 'k' || n, to_jsonb(n), now() + n * interval '1 ms' FROM generate_series(1, $2::int) n`,
		"resource_snapshots": `INSERT INTO run_resource_snapshots (run_id, memory_mb, created_at) SELECT $1, n, now() + n * interval '1 ms' FROM generate_series(1, $2::int) n`,
		"attempts": `INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, outcome, finished_at)
			SELECT r.id, r.project_id, n, n, 'failed', now() FROM runs r, generate_series(1, $2::int) n WHERE r.id = $1`,
	}
	newest := map[string]func(domain.DebugBundle) (int, string){
		"checkpoints": func(d domain.DebugBundle) (int, string) {
			return len(d.Checkpoints), string(d.Checkpoints[len(d.Checkpoints)-1].State)
		},
		"outputs": func(d domain.DebugBundle) (int, string) {
			return len(d.Outputs), string(d.Outputs[len(d.Outputs)-1].Value)
		},
		"resource_snapshots": func(d domain.DebugBundle) (int, string) {
			return len(d.ResourceSnapshots), fmt.Sprint(d.ResourceSnapshots[len(d.ResourceSnapshots)-1].MemoryMB)
		},
		"attempts": func(d domain.DebugBundle) (int, string) {
			return len(d.Attempts), fmt.Sprint(d.Attempts[len(d.Attempts)-1].Attempt)
		},
	}
	caps := map[string]int{
		"checkpoints": domain.DebugBundleCheckpoints, "outputs": domain.DebugBundleOutputs,
		"resource_snapshots": domain.DebugBundleResourceSnapshots, "attempts": domain.DebugBundleAttempts,
	}
	for part, limit := range caps {
		t.Run("DBG-019 "+part+" keep the newest rows up to the cap and one over is named", func(t *testing.T) {
			for _, rows := range []int{limit - 1, limit, limit + 1} {
				run := b.run(t, func(r *domain.JobRun) { r.Status = domain.RunStateCompleted })
				b.exec(t, insert[part], run.ID, rows)
				bundle, _ := b.bundle(t, run.ID)
				kept, last := newest[part](bundle)
				assert.Equal(t, min(rows, limit), kept)
				assert.Equal(t, fmt.Sprint(rows), last)
				if rows <= limit {
					assert.Empty(t, bundle.Truncated)
				} else {
					assert.Equal(t, []domain.DebugTruncation{{Part: domain.DebugWord(part), LeftOut: 1, Reason: domain.DebugTruncatedLimit}}, bundle.Truncated)
				}
			}
		})
	}
}

func TestDebugBundleOfPipelineRun(t *testing.T) {
	b := newBundleReader(t)
	runID := b.own["pipelineRun"]
	const failure = "order of Jane Doe failed"
	b.exec(t, `UPDATE runs SET state = 'failed', failure_reason = 'job_error', error = $2, finished_at = now(),
		payload = '{"email":"jane@example.com","plan":"pro"}', metadata = '{"note":"sk_live_0123456789abcdefABCDEF"}' WHERE id = $1`, runID, failure)
	here, elsewhere := b.run(t, nil), b.run(t, nil)
	b.exec(t, `UPDATE runs SET environment_id = $2 WHERE id = $1`, here.ID, b.own["env"])
	other := domain.NewIDString()
	b.exec(t, `INSERT INTO environments (id, project_id, name, slug) VALUES ($1, $2, 'other', 'other')`, other, b.mine)
	b.exec(t, `UPDATE runs SET environment_id = $2 WHERE id = $1`, elsewhere.ID, other)
	for i, jobRun := range []string{here.ID, elsewhere.ID} {
		step, ref := domain.NewIDString(), fmt.Sprintf("step-%d", i)
		b.exec(t, `INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status, output, error, created_at)
			VALUES ($1, $2, $3, $4, $5, 'failed', '{"email":"jane@example.com","ok":true}', $6, now() - make_interval(hours => $7))`,
			step, runID, domain.NewIDString(), ref, jobRun, failure, i)
		b.exec(t, `INSERT INTO pipeline_step_decisions (pipeline_run_id, step_run_id, step_ref, decision_type, decision, explanation, details)
			VALUES ($1, $2, $3, 'condition', 'skip', 'condition evaluated to false', '{"email":"jane@example.com"}')`, runID, step, ref)
	}
	hash := strings.Repeat("b", 64)
	b.exec(t, `INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref, status, output_ref, created_at)
		VALUES (uuidv7(), $1, uuidv7(), 'large', 'completed', $2, now() + interval '1 hour')`,
		runID, `{"key":"values/p/step","size":9000000,"sha256":"`+hash+`"}`)
	rec := b.read(b.key, http.MethodPatch, "/v2/settings/general", `{"hidden_fields":["email"]}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	t.Run("DBG-014 the bundle has the run, its step runs and what was decided, under the hidden fields", func(t *testing.T) {
		bundle, body := b.bundle(t, runID)
		assert.Equal(t, domain.RunKindPipeline, bundle.Kind)
		assert.Nil(t, bundle.Run)
		require.NotNil(t, bundle.PipelineRun)
		assert.Equal(t, domain.WfStatusFailed, bundle.PipelineRun.Status)
		assert.Regexp(t, `^the pipeline run failed \(hmac-sha256:`, bundle.PipelineRun.Error)
		assert.Contains(t, string(bundle.PipelineRun.Payload), `"plan":"pro"`)
		require.Len(t, bundle.StepRuns, 3)
		assert.Equal(t, &domain.ValueRef{Key: "values/p/step", Size: 9_000_000, SHA256: hash}, bundle.StepRuns[2].OutputRef)
		assert.Empty(t, bundle.StepRuns[2].Output, "a large output is its reference")
		assert.Equal(t, []string{"step-1", "step-0", "large"}, lo.Map(bundle.StepRuns, func(s domain.PipelineStepRun, _ int) string { return s.StepRef }), "in time order")
		assert.Regexp(t, `^the step failed \(hmac-sha256:`, bundle.StepRuns[0].Error)
		require.Len(t, bundle.StepDecisions, 2)
		assert.Equal(t, "condition evaluated to false", bundle.StepDecisions[0].Explanation)
		for _, secret := range []string{"jane@example.com", "Jane Doe", "sk_live_"} {
			assert.NotContains(t, body, secret)
		}
		assert.Contains(t, body, `"events":[`)
		assert.False(t, bundle.InProgress)
	})

	t.Run("DBG-014 it takes runs:read as every route of runs does", func(t *testing.T) {
		rec := b.get(b.apiKey(t, `["runs:read"]`, ""), runID)
		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, http.StatusForbidden, b.get(b.apiKey(t, `["pipelines:read"]`, ""), runID).Code)
	})

	t.Run("DBG-014 a key of an environment reads the runs it covers and the steps that ran in it", func(t *testing.T) {
		bound := b.apiKey(t, `["runs:read","pipelines:read"]`, b.own["env"])
		b.exec(t, `UPDATE runs SET environment_id = $2 WHERE id = $1`, runID, other)
		direct := b.read(bound, http.MethodGet, "/v2/runs/"+runID, "")
		require.Equal(t, http.StatusNotFound, direct.Code, "the route of the pipeline run refuses it")
		refused, missing := b.get(bound, runID), domain.NewIDString()
		assert.Equal(t, b.answer(b.get(bound, missing), missing), b.answer(refused, runID))

		b.exec(t, `UPDATE runs SET environment_id = $2 WHERE id = $1`, runID, b.own["env"])
		rec := b.get(bound, runID)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var bundle domain.DebugBundle
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &bundle))
		require.Len(t, bundle.StepRuns, 2, "a step that made no run is in the environment of the pipeline run")
		assert.Equal(t, "step-0", bundle.StepRuns[0].StepRef)
		assert.Equal(t, "large", bundle.StepRuns[1].StepRef)
		require.Len(t, bundle.StepDecisions, 1)
		assert.Equal(t, "step-0", bundle.StepDecisions[0].StepRef)
		assert.Empty(t, bundle.Truncated, "a step of another environment is not counted as left out")
	})

	t.Run("DBG-031 the step of a hidden run is without its output and error", func(t *testing.T) {
		b.exec(t, `UPDATE runs SET state = 'dead_letter', failure_reason = 'job_error', finished_at = now(), visible_until = now() WHERE id = $1`, here.ID)
		bundle, _ := b.bundle(t, runID)
		require.Len(t, bundle.StepRuns, 3)
		assert.NotEmpty(t, bundle.StepRuns[0].Error, "the run of another step is not hidden")
		assert.NotEmpty(t, bundle.StepRuns[0].Output)
		assert.Equal(t, here.ID, bundle.StepRuns[1].JobRunID)
		assert.Empty(t, bundle.StepRuns[1].Error)
		assert.Empty(t, bundle.StepRuns[1].Output)
	})
}

func TestDebugBundleOfWorkflowRun(t *testing.T) {
	b := newBundleReader(t)
	runID := b.own["workflowRun"]
	hash := strings.Repeat("a", 64)
	for i, row := range []struct{ name, kind, state, result, ref, failure string }{
		{name: "charge", kind: "run", state: "failed", failure: `{"type":"card_declined","message":"card of Jane Doe","data":{"url":"https://a.test/?sig=hidden-signature"}}`},
		{name: "report", kind: "run", state: "completed", ref: `{"key":"values/p/v","size":9000000,"sha256":"` + hash + `"}`},
		{name: "lookup", kind: "run", state: "completed", result: `{"plan":"pro","token":"sk_live_0123456789abcdefABCDEF"}`},
	} {
		b.exec(t, `INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, attempt, saved_claim, branch, name, kind, state, result, result_ref, error, started_at)
			VALUES ($1, uuidv7(), $2, $3, 2, 1, '', $4, $5, $6, NULLIF($7, '')::json, NULLIF($8, '')::json, NULLIF($9, '')::json, now() - make_interval(mins => 10 - $3))`,
			runID, b.mine, i, row.name, row.kind, row.state, row.result, row.ref, row.failure)
	}

	t.Run("DBG-015 the bundle has the step journal, with a large result as its reference", func(t *testing.T) {
		bundle, body := b.bundle(t, runID)
		assert.Equal(t, domain.RunKindWorkflow, bundle.Kind)
		require.Len(t, bundle.Steps, 3)
		charge, report, lookup := bundle.Steps[0], bundle.Steps[1], bundle.Steps[2]
		assert.Equal(t, "charge", charge.Name)
		assert.Equal(t, domain.DebugWord("failed"), charge.State)
		assert.Equal(t, 2, charge.Attempt)
		require.NotNil(t, charge.Error)
		assert.Equal(t, "card_declined", charge.Error.Type)
		assert.Regexp(t, `^hmac-sha256:`, charge.Error.Message)
		assert.Equal(t, 1, report.Counter)
		assert.Empty(t, report.Result)
		assert.Equal(t, &domain.ValueRef{Key: "values/p/v", Size: 9_000_000, SHA256: hash}, report.ResultRef)
		assert.Contains(t, string(lookup.Result), `"plan":"pro"`)
		for _, secret := range []string{"Jane Doe", "hidden-signature", "sk_live_"} {
			assert.NotContains(t, body, secret)
		}
	})
}

// TestDebugBundleAccess covers who gets a bundle and what a caller learns who does not.
func TestDebugBundleAccess(t *testing.T) {
	ctx := context.Background()
	b := newBundleReader(t)

	t.Run("DBG-035 a key without runs:read is refused", func(t *testing.T) {
		rec := b.get(b.apiKey(t, `["jobs:read","pipelines:read","dead-letters:read"]`, ""), b.own["run"])
		assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		assert.NotContains(t, rec.Body.String(), `"run"`)
	})

	t.Run("DBG-033 a run of another project costs and answers the same as none at all", func(t *testing.T) {
		counter := &statementCounter{}
		cfg := b.api.pool.Config()
		cfg.ConnConfig.Tracer = counter
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		scoped := store.NewScopedPool(pool, pool, false)
		srv := NewServer(ServerDeps{
			Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
			Store:  store.NewWithContextRouting(scoped), Queue: newTriggerLimitPgQueQueue(t, b.api.db), TxPool: scoped,
		})
		closeOnCleanup(t, srv)
		counted := *b.hiddenRuns.tenancySweep
		counted.api.srv = srv
		reader := &bundleReader{hiddenRuns: &hiddenRuns{tenancySweep: &counted}}

		for name, caller := range map[string]http.Header{"key": b.key, "environment key": b.apiKey(t, `["runs:read","pipelines:read"]`, b.own["env"])} {
			reader.get(caller, domain.NewIDString()) // Fills the caches of the key.
			missingID := domain.NewIDString()
			counter.reset()
			missing := reader.get(caller, missingID)
			want := statementsOnRuns(counter)
			require.NotEmpty(t, want)
			require.Equal(t, http.StatusNotFound, missing.Code)
			for _, kind := range []string{"run", "pipelineRun", "workflowRun"} {
				counter.reset()
				foreign := reader.get(caller, b.ids[kind])
				assert.Equal(t, reader.answer(missing, missingID), reader.answer(foreign, b.ids[kind]), "%s as %s", kind, name)
				assert.Equal(t, want, statementsOnRuns(counter), "%s as %s", kind, name)
			}
		}
	})

	t.Run("DBG-032 a run that retention deleted is gone with every part", func(t *testing.T) {
		run := b.run(t, func(r *domain.JobRun) { r.DebugMode = true })
		b.sdk(t, run.ID, "/checkpoints", `{"state":{"step":1}}`)
		b.sdk(t, run.ID, "/events", `{"events":[{"message":"working"}]}`)
		b.sdk(t, run.ID, "/resource-snapshots", `{"memory_mb":1}`)
		require.NoError(t, b.api.admin.UpsertRunOutput(ctx, &domain.RunOutput{RunID: run.ID, OutputKey: "k", Value: json.RawMessage(`1`)}))
		b.bundle(t, run.ID)
		b.exec(t, `UPDATE runs SET state = 'completed', created_at = now() - interval '400 days', finished_at = now() - interval '400 days' WHERE id = $1`, run.ID)

		cutoff := time.Now().AddDate(0, 0, -300)
		deleted, err := b.api.admin.DeleteRetainedRuns(ctx, scopeOf(t, b.mine), store.RunRetentionCutoffs{Finished: cutoff, DeadLetter: cutoff}, 10)
		require.NoError(t, err)
		require.Equal(t, int64(1), deleted)
		rec, missing := b.get(b.key, run.ID), domain.NewIDString()
		assert.Equal(t, b.answer(b.get(b.key, missing), missing), b.answer(rec, run.ID))
		for _, table := range []string{"run_events", "run_checkpoints", "run_outputs", "run_resource_snapshots", "run_attempts", "run_timeline_counts"} {
			assert.Zero(t, b.api.count(t, `SELECT count(*) FROM `+table+` WHERE run_id = $1`, run.ID), table)
		}
	})

	t.Run("DBG-038 a part that cannot be read fails the whole call", func(t *testing.T) {
		b.exec(t, `REVOKE SELECT ON run_outputs FROM strait_app`)
		defer b.exec(t, `GRANT SELECT ON run_outputs TO strait_app`)
		rec := b.get(b.key, b.own["run"])
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		assert.Contains(t, rec.Body.String(), `"code":"internal_error"`)
		assert.NotContains(t, rec.Body.String(), "attempts")
	})

	t.Run("DBG-039 a database that is down is an error with no part of a bundle", func(t *testing.T) {
		b.api.pool.Close()
		rec := b.get(b.key, b.own["run"])
		assert.GreaterOrEqual(t, rec.Code, http.StatusInternalServerError)
		assert.Contains(t, rec.Body.String(), `"code"`)
		assert.NotContains(t, rec.Body.String(), "attempts")
	})
}
