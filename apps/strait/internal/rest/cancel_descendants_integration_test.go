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

func TestIntegration_CancelReachesEveryDescendant(t *testing.T) {
	ctx := context.Background()
	f := newSpawnFixture(t, "")
	run := func(t *testing.T, state domain.RunStateName, parentID string) *domain.JobRun {
		t.Helper()
		opts := &testutil.RunOpts{Status: &state}
		if parentID != "" {
			opts.ParentRunID = &parentID
		}
		return testutil.MustCreateRun(t, ctx, f.q, f.job, opts)
	}
	state := func(t *testing.T, id string) domain.RunStateName {
		t.Helper()
		got, err := f.q.GetRun(ctx, id)
		require.NoError(t, err)
		return got.Status
	}
	cancel := func(t *testing.T, id string) {
		t.Helper()
		w := httptest.NewRecorder()
		publicidtest.Customer(f.srv).ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/runs/"+id+"/cancel", "", f.job.ProjectID))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	}

	t.Run("RUNS-233 a cancel reaches the child of a child that already finished", func(t *testing.T) {
		parent := run(t, domain.RunStateRunning, "")
		child := run(t, domain.RunStateRunning, parent.ID)
		grandchild := run(t, domain.RunStateRunning, child.ID)
		require.NoError(t, f.q.UpdateRunStatus(ctx, child.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))

		cancel(t, parent.ID)

		assert.Equal(t, domain.RunStateCanceled, state(t, parent.ID))
		assert.Equal(t, domain.RunStateCanceled, state(t, grandchild.ID))
	})

	t.Run("RUNS-233 a repeated cancel finishes one that stopped after the parent", func(t *testing.T) {
		parent := run(t, domain.RunStateRunning, "")
		child := run(t, domain.RunStateRunning, parent.ID)
		// What a process that dies after it committed the parent's cancel leaves behind.
		require.NoError(t, f.q.UpdateRunStatus(ctx, parent.ID, domain.RunStateRunning, domain.RunStateCanceled,
			map[string]any{"finished_at": time.Now()}))

		cancel(t, parent.ID)

		assert.Equal(t, domain.RunStateCanceled, state(t, child.ID))
	})

	t.Run("RUNS-233 a bulk cancel reaches the grandchildren", func(t *testing.T) {
		parent := run(t, domain.RunStateRunning, "")
		child := run(t, domain.RunStateRunning, parent.ID)
		grandchild := run(t, domain.RunStateRunning, child.ID)

		w := httptest.NewRecorder()
		publicidtest.Customer(f.srv).ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/runs/bulk-cancel",
			`{"run_ids":["`+parent.ID+`"]}`, f.job.ProjectID))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		require.Equal(t, domain.RunStateCanceled, state(t, child.ID))
		assert.Equal(t, domain.RunStateCanceled, state(t, grandchild.ID))
	})
}

// oneCancelRoute cancels one run with the route for one run.
func oneCancelRoute() bulkCancelRoute {
	return bulkCancelRoute{name: "of one run", request: func(f *pipelineRouteFixture, runID string) *http.Request {
		return authedProjectRequest(http.MethodPost, "/v2/runs/"+runID+"/cancel", "", f.project)
	}}
}

func (f *pipelineRouteFixture) serve(request *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	publicidtest.Customer(f.srv).ServeHTTP(w, request)
	return w
}

func TestIntegration_CancelOfATreeInOneTransaction(t *testing.T) {
	ctx := context.Background()
	const running, canceled = domain.RunStateRunning, domain.RunStateCanceled

	for _, route := range []bulkCancelRoute{oneCancelRoute(), bulkCancelRoutes()[0]} {
		t.Run("RUNS-476 a cancel "+route.name+" that stops between the run and its children leaves both, and a repeat ends them", func(t *testing.T) {
			f := newPipelineRouteFixture(t)
			parent := f.runOfNewJob(t, running, nil)
			child := f.runOfNewJob(t, running, parent)
			grandchild := f.runOfNewJob(t, running, child)
			// The connection of the cancel dies at the move of the child, which comes after that of the parent.
			_, err := f.db.Pool.Exec(ctx, `
				CREATE FUNCTION test_drop_connection() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); PERFORM pg_sleep(1); RETURN NEW; END $$`)
			require.NoError(t, err)
			_, err = f.db.Pool.Exec(ctx, `CREATE TRIGGER test_drop_connection BEFORE UPDATE ON runs FOR EACH ROW
				WHEN (NEW.id = '`+child.ID+`') EXECUTE FUNCTION test_drop_connection()`)
			require.NoError(t, err)
			drop := func() error {
				_, err := f.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_drop_connection() CASCADE`)
				return err
			}
			t.Cleanup(func() { _ = drop() })

			w := f.serve(route.request(f, parent.ID))
			require.GreaterOrEqual(t, w.Code, http.StatusInternalServerError, w.Body.String())
			for _, run := range []*domain.JobRun{parent, child, grandchild} {
				f.assertState(t, run, running, "after the stop")
			}

			require.NoError(t, drop())
			w = f.serve(route.request(f, parent.ID))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			for _, run := range []*domain.JobRun{parent, child, grandchild} {
				f.assertState(t, run, canceled, "after the repeat")
			}
		})

		t.Run("RUNS-482 a client that goes away during a cancel "+route.name+" leaves all or nothing canceled", func(t *testing.T) {
			f := newPipelineRouteFixture(t)
			parent := f.runOfNewJob(t, running, nil)
			child := f.runOfNewJob(t, running, parent)
			hold, err := f.db.Pool.Begin(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = hold.Rollback(context.Background()) })
			_, err = hold.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, child.ID)
			require.NoError(t, err)

			requestCtx, leave := context.WithCancel(ctx)
			defer leave()
			wg := tasks.New(t)
			wg.Go(func() { f.serve(route.request(f, parent.ID).WithContext(requestCtx)) })
			require.Eventually(t, func() bool {
				var waiting int
				err := f.db.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
					WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
				return err == nil && waiting > 0
			}, 10*time.Second, 10*time.Millisecond, "the cancel did not wait for the child")
			leave()
			wg.Wait()
			require.NoError(t, hold.Commit(ctx))

			f.assertState(t, parent, running, "the parent")
			f.assertState(t, child, running, "the child")
		})

		t.Run("RUNS-483 a cancel "+route.name+" reaches more children than a page and the runs below them", func(t *testing.T) {
			f := newPipelineRouteFixture(t)
			parent := f.runOfNewJob(t, running, nil)
			child := f.runOfNewJob(t, running, parent)
			for range 149 {
				testutil.MustCreateRun(t, ctx, f.q, f.job, &testutil.RunOpts{ParentRunID: &parent.ID})
			}
			for range 5 {
				testutil.MustCreateRun(t, ctx, f.q, f.job, &testutil.RunOpts{ParentRunID: &child.ID})
			}

			w := f.serve(route.request(f, parent.ID))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			var left int
			require.NoError(t, f.db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE state <> 'canceled'`).Scan(&left))
			assert.Zero(t, left)
		})
	}

	t.Run("PIPE-241 a bulk cancel releases what waits for any end of a grandchild run", func(t *testing.T) {
		f := newPipelineRouteFixture(t)
		run := f.runOfNewJob(t, domain.RunStateQueued, nil)
		grandchild := f.runOfNewJob(t, domain.RunStateQueued, f.runOfNewJob(t, domain.RunStateQueued, run))
		released := f.waitingOn(t, grandchild, "any")

		w := f.serve(bulkCancelRoutes()[0].request(f, run.ID))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		f.assertState(t, released, domain.RunStateQueued, "any")
	})

	t.Run("REST-517 a bulk cancel leaves the runs below a run that had finished", func(t *testing.T) {
		f := newPipelineRouteFixture(t)
		done, stopped := f.runOfNewJob(t, running, nil), f.runOfNewJob(t, running, nil)
		kept, ended := f.runOfNewJob(t, running, done), f.runOfNewJob(t, running, stopped)
		require.NoError(t, f.q.UpdateRunStatus(ctx, done.ID, running, domain.RunStateCompleted, nil))

		w := f.serve(authedProjectRequest(http.MethodPost, "/v2/runs/bulk-cancel",
			`{"run_ids":["`+done.ID+`","`+stopped.ID+`"]}`, f.project))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		f.assertState(t, kept, running, "the child of the run that had completed")
		f.assertState(t, ended, canceled, "the child of the canceled run")
	})

	t.Run("RUNS-484 a cancel by filter ends the runs below a resumed run", func(t *testing.T) {
		f := newPipelineRouteFixture(t)
		parent := testutil.MustCreateRun(t, ctx, f.q, f.job, &testutil.RunOpts{})
		child := f.runOfNewJob(t, running, parent)

		w := f.serve(bulkCancelRoutes()[1].request(f, parent.ID))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		f.assertState(t, parent, canceled, "the run the filter took")
		f.assertState(t, child, canceled, "the run below it")
	})
}
