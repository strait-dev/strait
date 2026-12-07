//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
)

// spawnFixture is a server on the real store with one project and the job its runs spawn.
type spawnFixture struct {
	db  *testutil.TestDB
	q   *store.Queries
	srv *Server
	job *domain.Job
}

// awaitedWrites is what one run's awaited spawns have left behind.
type awaitedWrites struct {
	Parent                   domain.RunStateName
	Children, Waiting, Total int
}

func newSpawnFixture(t *testing.T, usageLimits string) *spawnFixture {
	t.Helper()
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	q := store.NewWithContextRouting(db.Pool)
	deps := ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:  q,
		Queue:  newTriggerLimitPgQueQueue(t, db),
	}
	if usageLimits != "" {
		limits, err := usage.ParseLimits(usageLimits)
		require.NoError(t, err)
		deps.ResourceLimit, err = usage.New(usage.Options{Store: usage.PGStore{}, DB: db.Pool, Limits: limits})
		require.NoError(t, err)
	}
	srv := NewServer(deps)
	t.Cleanup(srv.Close)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "awaited spawn project")
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	return &spawnFixture{db: db, q: q, srv: srv, job: job}
}

func (f *spawnFixture) newParent(t *testing.T) *domain.JobRun {
	t.Helper()
	status := domain.RunStateRunning
	return testutil.MustCreateRun(t, context.Background(), f.q, f.job, &testutil.RunOpts{Status: &status})
}

func (f *spawnFixture) call(t *testing.T, runID, route, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	f.srv.ServeHTTP(w, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/"+runID+"/"+route, runID, body))
	return w
}

func (f *spawnFixture) spawn(t *testing.T, parentID string) *httptest.ResponseRecorder {
	t.Helper()
	return f.call(t, parentID, "spawn",
		`{"job_slug":"`+f.job.Slug+`","project_id":"`+f.job.ProjectID+`","await_completion":true,"await_timeout_secs":300}`)
}

// mustSpawn spawns an awaited child and returns its ID and the event key the parent waits on.
func (f *spawnFixture) mustSpawn(t *testing.T, parentID string) (childID, eventKey string) {
	t.Helper()
	w := f.spawn(t, parentID)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	var body struct {
		ID            string `json:"id"`
		AwaitEventKey string `json:"await_event_key"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	return body.ID, body.AwaitEventKey
}

// completeChild runs the child to its end through the SDK, which resumes the parent.
func (f *spawnFixture) completeChild(t *testing.T, childID string) {
	t.Helper()
	require.NoError(t, f.q.UpdateRunStatus(context.Background(), childID, domain.RunStateQueued, domain.RunStateRunning, nil))
	w := f.call(t, childID, "complete", `{}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
}

func (f *spawnFixture) read(t *testing.T, parentID string) awaitedWrites {
	t.Helper()
	var got awaitedWrites
	require.NoError(t, f.db.Pool.QueryRow(context.Background(), `
		SELECT r.state,
		       (SELECT count(*) FROM runs c WHERE c.parent_run_id = r.id),
		       (SELECT count(*) FROM event_triggers e WHERE e.job_run_id = r.id AND e.status = 'waiting'),
		       (SELECT count(*) FROM event_triggers e WHERE e.job_run_id = r.id)
		FROM runs r WHERE r.id = $1`, parentID).Scan(&got.Parent, &got.Children, &got.Waiting, &got.Total))
	return got
}

func (f *spawnFixture) triggerStatuses(t *testing.T, parentID string) []string {
	t.Helper()
	rows, err := f.db.Pool.Query(context.Background(),
		`SELECT status FROM event_triggers WHERE job_run_id = $1 ORDER BY id`, parentID)
	require.NoError(t, err)
	defer rows.Close()
	var statuses []string
	for rows.Next() {
		var status string
		require.NoError(t, rows.Scan(&status))
		statuses = append(statuses, status)
	}
	require.NoError(t, rows.Err())
	return statuses
}

func (f *spawnFixture) expireWaits(t *testing.T, parentID string) {
	t.Helper()
	_, err := f.db.Pool.Exec(context.Background(),
		`UPDATE event_triggers SET expires_at = now() - interval '1 minute' WHERE job_run_id = $1`, parentID)
	require.NoError(t, err)
}

func reapOnce(s scheduler.ReaperStore) {
	scheduler.NewReaper(s, time.Second, time.Hour, 0, 0, false, nil).ReapOnce(context.Background())
}

// TestIntegration_SDKSpawnAwaited pins the writes of an awaited spawn: the parent's move to
// waiting, the child, and the event the parent waits on commit together under the claim of
// the token, or none of them does.
func TestIntegration_SDKSpawnAwaited(t *testing.T) {
	ctx := context.Background()
	f := newSpawnFixture(t, "")

	t.Run("ACC-089 the parent waits on the child it was given", func(t *testing.T) {
		parent := f.newParent(t)

		childID, eventKey := f.mustSpawn(t, parent.ID)

		assert.Equal(t, awaitedWrites{Parent: domain.RunStateWaiting, Children: 1, Waiting: 1, Total: 1}, f.read(t, parent.ID))
		assert.Equal(t, "spawn-await:"+childID, eventKey)
		var key string
		require.NoError(t, f.db.Pool.QueryRow(ctx, `SELECT event_key FROM event_triggers WHERE job_run_id = $1`, parent.ID).Scan(&key))
		assert.Equal(t, eventKey, key)
	})

	t.Run("ACC-089 two awaited spawns at once both land", func(t *testing.T) {
		for range 10 {
			parent := f.newParent(t)
			var codes [2]int
			var wg conc.WaitGroup
			for i := range codes {
				wg.Go(func() { codes[i] = f.spawn(t, parent.ID).Code })
			}
			wg.Wait()

			require.Equal(t, [2]int{http.StatusCreated, http.StatusCreated}, codes)
			require.Equal(t, awaitedWrites{Parent: domain.RunStateWaiting, Children: 2, Waiting: 2, Total: 2}, f.read(t, parent.ID))
		}
	})

	t.Run("ACC-089 an event that cannot be written leaves no child and no wait", func(t *testing.T) {
		parent := f.newParent(t)
		_, err := f.db.Pool.Exec(ctx, `
			CREATE FUNCTION refuse_event_trigger() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN RAISE EXCEPTION 'event trigger refused'; END $$;
			CREATE TRIGGER refuse_event_trigger BEFORE INSERT ON event_triggers
			FOR EACH ROW EXECUTE FUNCTION refuse_event_trigger()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := f.db.Pool.Exec(ctx, `
				DROP TRIGGER refuse_event_trigger ON event_triggers;
				DROP FUNCTION refuse_event_trigger()`)
			require.NoError(t, err)
		})

		w := f.spawn(t, parent.ID)

		assert.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateRunning}, f.read(t, parent.ID))
	})
}

// resumeAfterList resumes a run after the reaper has listed its expired wait.
type resumeAfterList struct {
	*store.Queries
	resume func()
}

func (s resumeAfterList) ListExpiredEventTriggers(ctx context.Context) ([]domain.EventTrigger, error) {
	triggers, err := s.Queries.ListExpiredEventTriggers(ctx)
	s.resume()
	return triggers, err
}

// resumeBeforeRead resumes a run after the reaper has marked its wait and before it reads
// the run to time it out.
type resumeBeforeRead struct {
	*store.Queries
	resume func()
}

func (s resumeBeforeRead) GetRun(ctx context.Context, id string) (*domain.JobRun, error) {
	s.resume()
	return s.Queries.GetRun(ctx, id)
}

// TestIntegration_SDKSpawnAwaitedResume pins that the wait of an awaited spawn ends with the
// wait: a parent that is queued again is never timed out by it.
func TestIntegration_SDKSpawnAwaitedResume(t *testing.T) {
	ctx := context.Background()
	f := newSpawnFixture(t, "")

	t.Run("SDK-092 a parent its child resumed outlives the wait", func(t *testing.T) {
		parent := f.newParent(t)
		childID, _ := f.mustSpawn(t, parent.ID)

		f.completeChild(t, childID)
		require.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
		f.expireWaits(t, parent.ID)
		reapOnce(f.q)

		assert.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
		assert.Equal(t, []string{domain.EventTriggerStatusCanceled}, f.triggerStatuses(t, parent.ID))
	})

	t.Run("SDK-092 an event for one child closes the waits on the others", func(t *testing.T) {
		parent := f.newParent(t)
		_, first := f.mustSpawn(t, parent.ID)
		f.mustSpawn(t, parent.ID)
		trigger, err := f.q.GetEventTriggerByEventKeyForProject(ctx, first, f.job.ProjectID)
		require.NoError(t, err)

		require.NoError(t, f.q.ReceiveEventAndRequeueRun(ctx, trigger.ID, json.RawMessage(`{}`), time.Now(), parent.ID))

		assert.Equal(t, []string{domain.EventTriggerStatusReceived, domain.EventTriggerStatusCanceled}, f.triggerStatuses(t, parent.ID))
	})

	t.Run("SDK-092 a wait whose event never comes still times the parent out", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustSpawn(t, parent.ID)

		f.expireWaits(t, parent.ID)
		reapOnce(f.q)

		assert.Equal(t, domain.RunStateTimedOut, f.read(t, parent.ID).Parent)
		assert.Equal(t, []string{domain.EventTriggerStatusTimedOut}, f.triggerStatuses(t, parent.ID))
	})

	t.Run("SDK-092 a resume after the reaper listed the wait wins", func(t *testing.T) {
		parent := f.newParent(t)
		childID, _ := f.mustSpawn(t, parent.ID)
		f.expireWaits(t, parent.ID)

		reapOnce(resumeAfterList{Queries: f.q, resume: func() { f.completeChild(t, childID) }})

		assert.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
		assert.Equal(t, []string{domain.EventTriggerStatusCanceled}, f.triggerStatuses(t, parent.ID))
	})

	t.Run("SDK-092 a resume after the reaper marked the wait keeps the parent", func(t *testing.T) {
		parent := f.newParent(t)
		childID, _ := f.mustSpawn(t, parent.ID)
		f.expireWaits(t, parent.ID)
		var once bool

		reapOnce(resumeBeforeRead{Queries: f.q, resume: func() {
			if !once {
				once = true
				f.completeChild(t, childID)
			}
		}})

		assert.True(t, once)
		assert.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
	})
}
