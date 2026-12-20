//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// oneStepPipeline triggers a pipeline whose one step "work" has a queued job run.
func (f *pipelineRouteFixture) oneStepPipeline(t *testing.T) (pipelineRunID string, work *domain.PipelineStepRun) {
	t.Helper()
	ctx := context.Background()
	wf := testutil.MustCreatePipeline(t, ctx, f.q, &testutil.PipelineOpts{ProjectID: &f.project})
	require.NoError(t, testutil.AddPipelineStep(ctx, f.q, &domain.PipelineStep{
		PipelineID: wf.ID, StepRef: "work", StepType: domain.PipelineStepTypeJob, JobID: f.job.ID,
	}))
	run, err := f.srv.pipelineEngine.TriggerPipeline(ctx, wf.ID, f.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	work, err = f.q.GetStepRunByPipelineRunAndRef(ctx, run.ID, "work")
	require.NoError(t, err)
	return run.ID, work
}

type bulkCancelRoute struct {
	name    string
	request func(f *pipelineRouteFixture, jobRunID string) *http.Request
}

func bulkCancelRoutes() []bulkCancelRoute {
	return []bulkCancelRoute{
		{name: "by ids", request: func(f *pipelineRouteFixture, jobRunID string) *http.Request {
			return authedProjectRequest(http.MethodPost, "/v2/runs/bulk-cancel", `{"run_ids":["`+jobRunID+`"]}`, f.project)
		}},
		{name: "by filter", request: func(f *pipelineRouteFixture, _ string) *http.Request {
			return authedProjectRequest(http.MethodPost, "/v2/runs/bulk-cancel", `{"filter":{"job_id":"`+f.job.ID+`"}}`, f.project)
		}},
	}
}

func (f *pipelineRouteFixture) stepAdvanceTimers(t *testing.T, stepRunID string) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM timers WHERE kind = 'step_advance' AND subject_id = $1`, stepRunID).Scan(&n))
	return n
}

func TestIntegration_BulkCancelOfPipelineJobRuns(t *testing.T) {
	ctx := context.Background()

	for _, route := range bulkCancelRoutes() {
		t.Run("PIPE-235 a bulk cancel "+route.name+" moves the step in the same request", func(t *testing.T) {
			f := newPipelineRouteFixture(t)
			pipeline, work := f.oneStepPipeline(t)

			w := httptest.NewRecorder()
			publicidtest.Customer(f.srv).ServeHTTP(w, route.request(f, work.JobRunID))

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			status, steps := f.status(t, pipeline)
			assert.Equal(t, domain.StepCanceled, steps["work"])
			assert.True(t, status.IsTerminal(), status)
			assert.Zero(t, f.stepAdvanceTimers(t, work.ID), "no timer is left to move the step")
		})

		t.Run("PIPE-236 a bulk cancel "+route.name+" stands when the step cannot move, and a timer moves it", func(t *testing.T) {
			f := newPipelineRouteFixture(t)
			pipeline, work := f.oneStepPipeline(t)
			_, err := f.db.Pool.Exec(ctx, `
				CREATE FUNCTION test_refuse_step() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'step refused'; END $$`)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := f.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_step() CASCADE`)
				assert.NoError(t, err)
			})
			_, err = f.db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_step BEFORE UPDATE ON pipeline_step_runs
				FOR EACH ROW EXECUTE FUNCTION test_refuse_step()`)
			require.NoError(t, err)

			w := httptest.NewRecorder()
			publicidtest.Customer(f.srv).ServeHTTP(w, route.request(f, work.JobRunID))

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			jobRun, err := f.q.GetRun(ctx, work.JobRunID)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateCanceled, jobRun.Status)
			_, steps := f.status(t, pipeline)
			assert.Equal(t, domain.StepRunning, steps["work"])
			assert.Equal(t, 1, f.stepAdvanceTimers(t, work.ID))
		})

		t.Run("PIPE-237 a bulk cancel "+route.name+" takes the pipeline run before its job run", func(t *testing.T) {
			f := newPipelineRouteFixture(t)
			pipeline, work := f.oneStepPipeline(t)
			holder, err := f.db.Pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = holder.Rollback(ctx) }()
			_, err = holder.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR NO KEY UPDATE`, pipeline)
			require.NoError(t, err)

			wg := tasks.New(t)
			w := httptest.NewRecorder()
			wg.Go(func() { publicidtest.Customer(f.srv).ServeHTTP(w, route.request(f, work.JobRunID)) })
			require.Eventually(t, func() bool {
				var waiting bool
				err := f.db.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
					WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
				return err == nil && waiting
			}, 5*time.Second, 5*time.Millisecond)

			// A cancel of the pipeline run holds it and takes the job run next.
			_, err = holder.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE NOWAIT`, work.JobRunID)
			assert.NoError(t, err)
			require.NoError(t, holder.Rollback(ctx))
			wg.Wait()
			assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
		})
	}
}
