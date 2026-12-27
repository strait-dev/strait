//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
	"strait/internal/bigvalue/blobfake"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflowclient"
	"strait/internal/workflows"
)

// p530BigEnv is a bigResultEnv whose object store the test holds, so it can fail it and look into it.
type p530BigEnv struct {
	*bigResultEnv

	blob *blobfake.S3
}

func newP530BigEnv(t *testing.T) *p530BigEnv {
	t.Helper()
	b := newBranchDB(t)
	blob := blobfake.New()
	objects, err := bigvalue.NewS3Objects(blob, bigvalue.S3Options{Bucket: "values", KMSKeyID: "alias/values"})
	require.NoError(t, err)
	values, err := bigvalue.New(store.NewScopedPool(b.pool, b.pool, false), objects, bigvalue.Options{})
	require.NoError(t, err)
	e := &bigResultEnv{branchDB: b, values: values, saver: workflows.NewSaver(b.q)}
	steps := workflows.NewStepRoutes(e.saver, bigResultTokenKey)
	r := chi.NewRouter()
	r.Post("/v2/sdk/runs/{runID}/steps", steps.Save)
	r.Get("/v2/sdk/runs/{runID}/steps", steps.Read)
	r.Post("/v2/sdk/runs/{runID}/values", e.upload)
	r.Get("/v2/sdk/runs/{runID}/values/{id}", e.download)
	e.server = httptest.NewServer(r)
	t.Cleanup(e.server.Close)
	return &p530BigEnv{bigResultEnv: e, blob: blob}
}

func (e *p530BigEnv) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, e.pool.QueryRow(t.Context(), query, args...).Scan(&n))
	return n
}

func megabyte() jsontext.Value { return jsontext.Value(`"` + strings.Repeat("x", 1<<20) + `"`) }

// WFL-053 and WFL-054: the object store fails while a result of 1 MB is saved, whether for the write or for the key
// that seals it. No row is completed, no reference is left dangling, no value is owned and nothing is in the
// store, and the function of the step ran once: the failure is the upload's, so it is not run again for it.
func TestBigStepResult_WFL053_WFL054_AFailedUploadLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	for name, failure := range map[string]error{
		"WFL-053 the object store is down":             errors.New("the object store is down"),
		"WFL-054 the key that seals the value is gone": errors.New("KMS.DisabledException: the key is disabled"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newP530BigEnv(t)
			run := e.run(t)
			e.blob.Fail(failure)
			var ran int
			out := e.call(t, run, 1, func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
				return c.Run("big", func(context.Context, workflowclient.StepInfo) (any, error) {
					ran++
					return megabyte(), nil
				})
			})
			assert.Equal(t, workflowclient.OutcomeFailed, out.Outcome, "%+v", out)
			assert.Equal(t, 1, ran, "the function is not run again for an upload error")
			for key, row := range e.rows(t, run) {
				assert.NotEqual(t, store.StepStateCompleted, row.State, "row %s", key)
				assert.Nil(t, row.ResultRef, "no dangling reference in row %s", key)
				assert.Nil(t, row.Result)
			}
			assert.Empty(t, e.blob.Names(), "no object, and no plain copy of the result, in the store")
			assert.Zero(t, e.count(t, `SELECT count(*) FROM big_value_refs r JOIN big_values v ON v.id = r.value_id WHERE r.owner_id = $1`, run),
				"the run owns no value")
		})
	}
}

// WFL-055: a replay days after the result was written reads it: the journal row still names the value, which the run
// owns, and the sweeps of days since removed nothing of it.
func TestBigStepResult_WFL055_AReplayDaysLaterReadsTheValue(t *testing.T) {
	t.Parallel()
	e := newP530BigEnv(t)
	run := e.run(t)
	big := megabyte()
	out := e.call(t, run, 1, func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
		_, err := c.Run("big", func(context.Context, workflowclient.StepInfo) (any, error) { return big, nil })
		return nil, err
	})
	require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)

	for _, table := range []string{"big_values", "big_value_refs"} {
		_, err := e.pool.Exec(t.Context(), `UPDATE `+table+` SET created_at = created_at - interval '10 days'`)
		require.NoError(t, err, table)
	}
	_, err := e.pool.Exec(t.Context(), `UPDATE run_attempts SET claim_generation = 2 WHERE run_id = $1`, run)
	require.NoError(t, err)
	_, err = e.values.Sweep(t.Context(), 100)
	require.NoError(t, err)

	var seen jsontext.Value
	out = e.call(t, run, 2, func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
		value, err := c.Run("big", func(context.Context, workflowclient.StepInfo) (any, error) {
			t.Error("a saved step runs again")
			return "done", nil
		})
		seen = value
		return nil, err
	})
	require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)
	assert.Equal(t, string(big), string(seen), "the value of ten days ago reads back whole")
}

// WFL-057: retention deletes a workflow run that finished before the cutoff and, with it, the objects of its large
// results; a run inside the retention keeps its own.
func TestBigStepResult_WFL057_RetentionDeletesTheObjectsOfARunWithIt(t *testing.T) {
	t.Parallel()
	e := newP530BigEnv(t)
	save := func(run string) {
		out := e.call(t, run, 1, func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
			_, err := c.Run("big", func(context.Context, workflowclient.StepInfo) (any, error) { return megabyte(), nil })
			return nil, err
		})
		require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)
	}
	old, recent := e.run(t), e.run(t)
	save(old)
	save(recent)
	refOf := func(run string) string {
		var key string
		require.NoError(t, e.pool.QueryRow(t.Context(), `SELECT result_ref->>'key' FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&key))
		return key
	}
	oldKey, recentKey := refOf(old), refOf(recent)
	_, kept := e.blob.Object("values", oldKey)
	require.True(t, kept)

	for run, finished := range map[string]time.Time{old: time.Now().Add(-60 * 24 * time.Hour), recent: time.Now()} {
		results, err := e.q.MoveRuns(store.PlatformContext(t.Context(), store.PlatformScheduler), []store.RunMove{{
			RunID: run, From: domain.RunStateRunning, To: domain.RunStateCompleted, Fields: store.RunFields{FinishedAt: store.WriteTime(finished)},
		}})
		require.NoError(t, err)
		require.NoError(t, results[0])
	}
	_, err := e.pool.Exec(t.Context(), `UPDATE big_values SET upload_ends_at = now() - interval '1 second'`)
	require.NoError(t, err)
	_, err = e.pool.Exec(t.Context(), `UPDATE runs SET created_at = created_at - interval '60 days' WHERE id = $1`, old)
	require.NoError(t, err)
	cutoff := time.Now().Add(-30 * 24 * time.Hour)
	deleted, err := e.q.DeleteRetainedRuns(t.Context(), testutil.AccessProjectScope(e.project),
		store.RunRetentionCutoffs{Finished: cutoff, DeadLetter: cutoff}, 100)
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted, "only the old run is past the retention")
	_, err = e.values.Sweep(t.Context(), 100)
	require.NoError(t, err)

	_, kept = e.blob.Object("values", oldKey)
	assert.False(t, kept, "the objects of the deleted run go with it")
	_, kept = e.blob.Object("values", recentKey)
	assert.True(t, kept, "a run inside the retention keeps its own")
}

// WFL-059: a run with 100 steps that each hold a large result replays with 100 references, not the values: the
// journal that a call carries holds a few kilobytes, each row names its value and holds none. Each result here is
// 1 MB, so the values are 100 MB and the journal is a thousandth of that.
func TestBigStepResult_WFL059_AReplayCarriesReferencesNotValues(t *testing.T) {
	t.Parallel()
	e := newP530BigEnv(t)
	run := e.run(t)
	flow := func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
		for i := range 100 {
			if _, err := c.Run("step-"+itoa(i), func(context.Context, workflowclient.StepInfo) (any, error) { return megabyte(), nil }); err != nil {
				return nil, err
			}
		}
		return "done", nil
	}
	// A slow machine saves 100 MB in more time than the budget of one call, and the run goes on in the next.
	out := e.call(t, run, 1, flow)
	for claim := int64(2); out.Outcome == workflowclient.OutcomeContinue && claim <= 20; claim++ {
		_, err := e.pool.Exec(t.Context(), `UPDATE run_attempts SET claim_generation = $2 WHERE run_id = $1`, run, claim)
		require.NoError(t, err)
		out = e.call(t, run, claim, flow)
	}
	require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)

	page, err := e.saver.ReadSteps(t.Context(), workflows.Caller{RunID: run, ProjectID: e.project}, "", nil)
	require.NoError(t, err)
	require.Len(t, page.Steps, 100)
	for _, step := range page.Steps {
		assert.NotNil(t, step.ResultRef, step.Name)
		assert.Nil(t, step.Result, step.Name)
	}
	encoded, err := json.Marshal(page)
	require.NoError(t, err)
	assert.Less(t, len(encoded), 64<<10, "the replay request holds 100 references, not 100 MB")
	assert.Empty(t, page.Next, "the whole journal fits in the first page of a call")
}

func itoa(n int) string {
	return strings.TrimSpace(strings.Join([]string{jsonInt(n)}, ""))
}

func jsonInt(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
