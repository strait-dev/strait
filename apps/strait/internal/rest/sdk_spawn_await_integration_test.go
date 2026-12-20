//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/publicid/publicidtest"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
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

	q := store.NewWithContextRouting(appRoleScopedPool(t, db))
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
	closeOnCleanup(t, srv)
	withRunControls(t, srv)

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
	publicidtest.Customer(f.srv).ServeHTTP(w, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/"+runID+"/"+route, runID, body))
	return w
}

func (f *spawnFixture) spawn(t *testing.T, parentID string) *httptest.ResponseRecorder {
	t.Helper()
	return f.call(t, parentID, "spawn",
		`{"job_slug":"`+f.job.Slug+`","project_id":"`+f.job.ProjectID+`","payload":{},"await_completion":true,"await_timeout_secs":300}`)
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

// spawnDetached spawns a child the parent does not wait for and returns its ID.
func (f *spawnFixture) spawnDetached(t *testing.T, parentID string) string {
	t.Helper()
	w := f.call(t, parentID, "spawn", `{"job_slug":"`+f.job.Slug+`","project_id":"`+f.job.ProjectID+`","payload":{}}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	var body struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	return body.ID
}

func (f *spawnFixture) mustWaitForEvent(t *testing.T, runID string) {
	t.Helper()
	w := f.call(t, runID, "wait-for-event", `{"event_key":"order:`+runID+`"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
}

func (f *spawnFixture) startChild(t *testing.T, childID string) {
	t.Helper()
	require.NoError(t, f.q.UpdateRunStatus(context.Background(), childID, domain.RunStateQueued, domain.RunStateRunning, nil))
}

// completeChild runs the child to its end through the SDK, which tells the parent.
func (f *spawnFixture) completeChild(t *testing.T, childID string) {
	t.Helper()
	f.startChild(t, childID)
	w := f.call(t, childID, "complete", `{}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
}

func (f *spawnFixture) read(t *testing.T, parentID string) awaitedWrites {
	t.Helper()
	var got awaitedWrites
	require.NoError(t, f.db.Pool.QueryRow(context.Background(), `
		SELECT r.state,
		       (SELECT count(*) FROM runs c WHERE c.parent_run_id = r.id),
		       (SELECT count(*) FROM run_waits e WHERE e.job_run_id = r.id AND e.status = 'waiting'),
		       (SELECT count(*) FROM run_waits e WHERE e.job_run_id = r.id)
		FROM runs r WHERE r.id = $1`, parentID).Scan(&got.Parent, &got.Children, &got.Waiting, &got.Total))
	return got
}

func (f *spawnFixture) triggerStatuses(t *testing.T, parentID string) []string {
	t.Helper()
	rows, err := f.db.Pool.Query(context.Background(),
		`SELECT status FROM run_waits WHERE job_run_id = $1 ORDER BY id`, parentID)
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
		`WITH expired AS (
			UPDATE run_waits SET expires_at = now() - interval '1 minute' WHERE job_run_id = $1 RETURNING id
		)
		UPDATE timers SET fire_at = now() - interval '1 minute'
		 WHERE kind = 'event_timeout' AND subject_id IN (SELECT id FROM expired)`, parentID)
	require.NoError(t, err)
}

// fireTimers does what the timer leader does with the waits that came due.
func (f *spawnFixture) fireTimers(t *testing.T) error {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	engine := pipelines.NewPipelineEngine(f.q, newTriggerLimitPgQueQueue(t, f.db), logger)
	driver := pipelines.NewTimerDriver(f.q, pipelines.NewStepCallback(f.q, engine, logger), "", logger)
	_, err := driver.FireDue(context.Background())
	return err
}

// deliver fires the timers that are due until the events sent so far have reached their waits.
func (f *spawnFixture) deliver(t *testing.T) {
	t.Helper()
	for range 10 {
		var due int
		require.NoError(t, f.db.Pool.QueryRow(context.Background(),
			`SELECT count(*) FROM timers WHERE kind IN ('event_delivery', 'event_match') AND fire_at <= now()`).Scan(&due))
		if due == 0 {
			return
		}
		require.NoError(t, f.fireTimers(t))
	}
	t.Fatal("the events are still not delivered")
}

// openWait opens a wait of the run on a key, beside the ones it has.
func (f *spawnFixture) openWait(t *testing.T, runID, eventKey string) {
	t.Helper()
	require.NoError(t, f.q.CreateEventTrigger(context.Background(), &domain.EventTrigger{
		ID: uuid.Must(uuid.NewV7()).String(), EventKey: eventKey, ProjectID: f.job.ProjectID,
		SourceType: domain.EventSourceJobRun, JobRunID: runID, Status: domain.EventTriggerStatusWaiting,
		TimeoutSecs: 300, RequestedAt: time.Now(), ExpiresAt: time.Now().Add(5 * time.Minute),
		TriggerType: domain.TriggerTypeEvent,
	}))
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
		require.NoError(t, f.db.Pool.QueryRow(ctx, `SELECT event_key FROM run_waits WHERE job_run_id = $1`, parent.ID).Scan(&key))
		assert.Equal(t, eventKey, key)
	})

	t.Run("ACC-089 two awaited spawns at once both land", func(t *testing.T) {
		for range 10 {
			parent := f.newParent(t)
			var codes [2]int
			wg := tasks.New(t)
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
			CREATE TRIGGER refuse_event_trigger BEFORE INSERT ON run_waits
			FOR EACH ROW EXECUTE FUNCTION refuse_event_trigger()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := f.db.Pool.Exec(ctx, `
				DROP TRIGGER refuse_event_trigger ON run_waits;
				DROP FUNCTION refuse_event_trigger()`)
			require.NoError(t, err)
		})

		w := f.spawn(t, parent.ID)

		assert.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateRunning}, f.read(t, parent.ID))
	})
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
		require.NoError(t, f.fireTimers(t))

		assert.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
		assert.Equal(t, []string{domain.EventTriggerStatusCanceled}, f.triggerStatuses(t, parent.ID))
	})

	t.Run("SDK-092 an event for one wait of a run closes its other waits", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)
		f.openWait(t, parent.ID, "other:"+parent.ID)

		require.Equal(t, http.StatusCreated, f.send(t, "order:"+parent.ID, `{"payload":{}}`).Code)
		f.deliver(t)

		assert.Equal(t, []string{domain.EventTriggerStatusReceived, domain.EventTriggerStatusCanceled}, f.triggerStatuses(t, parent.ID))
	})
	t.Run("SDK-092 a wait whose event never comes still times the parent out", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustSpawn(t, parent.ID)

		f.expireWaits(t, parent.ID)
		require.NoError(t, f.fireTimers(t))

		assert.Equal(t, domain.RunStateTimedOut, f.read(t, parent.ID).Parent)
		assert.Equal(t, []string{domain.EventTriggerStatusTimedOut}, f.triggerStatuses(t, parent.ID))
	})

	t.Run("SDK-092 a resume after the wait came due wins", func(t *testing.T) {
		parent := f.newParent(t)
		childID, _ := f.mustSpawn(t, parent.ID)
		f.expireWaits(t, parent.ID)
		f.completeChild(t, childID)

		require.NoError(t, f.fireTimers(t))

		assert.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
		assert.Equal(t, []string{domain.EventTriggerStatusCanceled}, f.triggerStatuses(t, parent.ID))
	})

	t.Run("SDK-092 a resume under way when the wait expires keeps the parent", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustSpawn(t, parent.ID)
		f.expireWaits(t, parent.ID)
		// A resume moves the run and then closes its waits, in one transaction.
		resume, err := f.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = resume.Rollback(ctx) }()
		_, err = resume.Exec(ctx, `UPDATE runs SET state = 'queued' WHERE id = $1`, parent.ID)
		require.NoError(t, err)
		var fired error
		wg := tasks.New(t)
		wg.Go(func() { fired = f.fireTimers(t) })
		require.Eventually(t, func() bool {
			var blocked bool
			err := f.db.Pool.QueryRow(ctx, `
				SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&blocked)
			return err == nil && blocked
		}, 10*time.Second, 10*time.Millisecond)

		// The expiry waits for the run and has not taken the wait.
		_, err = resume.Exec(ctx, `SELECT 1 FROM run_waits WHERE job_run_id = $1 FOR UPDATE NOWAIT`, parent.ID)
		require.NoError(t, err)
		_, err = resume.Exec(ctx, `UPDATE run_waits SET status = 'canceled' WHERE job_run_id = $1`, parent.ID)
		require.NoError(t, err)
		require.NoError(t, resume.Commit(ctx))
		wg.Wait()

		require.NoError(t, fired)
		assert.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
		assert.Equal(t, []string{domain.EventTriggerStatusCanceled}, f.triggerStatuses(t, parent.ID))
	})

	t.Run("SDK-092 a child that finishes after its wait expired does not undo the timeout", func(t *testing.T) {
		parent := f.newParent(t)
		childID, _ := f.mustSpawn(t, parent.ID)
		f.startChild(t, childID)
		f.expireWaits(t, parent.ID)
		require.NoError(t, f.fireTimers(t))
		child, err := f.q.GetRun(ctx, childID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, child.Status, "the timeout of the parent ends the runs below it")

		late := f.call(t, childID, "complete", `{}`)

		assert.NotEqual(t, http.StatusOK, late.Code, late.Body.String())
		assert.Equal(t, domain.RunStateTimedOut, f.read(t, parent.ID).Parent)
	})

	t.Run("SDK-092 an expired wait does not end a run that was queued again", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)
		require.NoError(t, f.q.UpdateRunStatus(ctx, parent.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))
		f.expireWaits(t, parent.ID)

		require.NoError(t, f.fireTimers(t))

		assert.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
		assert.Equal(t, []string{domain.EventTriggerStatusTimedOut}, f.triggerStatuses(t, parent.ID))
	})

	// A wait marked on its own would leave the run waiting on something no timer fires again.
	t.Run("SDK-092 a timeout that cannot end the run leaves its wait open", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)
		f.expireWaits(t, parent.ID)
		_, err := f.db.Pool.Exec(ctx, `
			CREATE FUNCTION refuse_timeout() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN RAISE EXCEPTION 'timeout refused'; END $$;
			CREATE TRIGGER refuse_timeout BEFORE UPDATE ON runs
			FOR EACH ROW WHEN (NEW.state = 'timed_out') EXECUTE FUNCTION refuse_timeout()`)
		require.NoError(t, err)
		drop := func() {
			_, err := f.db.Pool.Exec(ctx, `DROP TRIGGER IF EXISTS refuse_timeout ON runs; DROP FUNCTION IF EXISTS refuse_timeout()`)
			require.NoError(t, err)
		}
		t.Cleanup(drop)

		require.NoError(t, f.fireTimers(t))
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateWaiting, Waiting: 1, Total: 1}, f.read(t, parent.ID))
		drop()
		// The failed timer waits out its backoff; make it due again.
		f.expireWaits(t, parent.ID)
		require.NoError(t, f.fireTimers(t))

		assert.Equal(t, domain.RunStateTimedOut, f.read(t, parent.ID).Parent)
		assert.Equal(t, []string{domain.EventTriggerStatusTimedOut}, f.triggerStatuses(t, parent.ID))
	})
}

// TestIntegration_SDKChildResume pins which finished child may queue a waiting parent: only one
// the parent awaits, only through that child's own wait, and only once nothing else is awaited.
func TestIntegration_SDKChildResume(t *testing.T) {
	f := newSpawnFixture(t, "")
	waiting := domain.RunStateWaiting

	t.Run("SDK-092 a child nobody awaits leaves a parent waiting on an event", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)
		child := f.spawnDetached(t, parent.ID)

		f.completeChild(t, child)

		assert.Equal(t, awaitedWrites{Parent: waiting, Children: 1, Waiting: 1, Total: 1}, f.read(t, parent.ID))
	})

	t.Run("SDK-092 an awaited child closes only its own wait", func(t *testing.T) {
		parent := f.newParent(t)
		f.mustWaitForEvent(t, parent.ID)
		child, _ := f.mustSpawn(t, parent.ID)

		f.completeChild(t, child)

		assert.Equal(t, awaitedWrites{Parent: waiting, Children: 1, Waiting: 1, Total: 2}, f.read(t, parent.ID))
		assert.ElementsMatch(t, []string{domain.EventTriggerStatusWaiting, domain.EventTriggerStatusCanceled},
			f.triggerStatuses(t, parent.ID))
	})

	t.Run("SDK-092 a parent of two awaited children is queued by the second to end", func(t *testing.T) {
		parent := f.newParent(t)
		first, _ := f.mustSpawn(t, parent.ID)
		second, _ := f.mustSpawn(t, parent.ID)

		f.completeChild(t, first)
		require.Equal(t, awaitedWrites{Parent: waiting, Children: 2, Waiting: 1, Total: 2}, f.read(t, parent.ID))
		f.startChild(t, second)
		w := f.call(t, second, "fail", `{"error":"boom"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		assert.Equal(t, awaitedWrites{Parent: domain.RunStateQueued, Children: 2, Total: 2}, f.read(t, parent.ID))
	})

	t.Run("SDK-092 a child nobody awaits does not hold the parent back", func(t *testing.T) {
		parent := f.newParent(t)
		awaited, _ := f.mustSpawn(t, parent.ID)
		f.spawnDetached(t, parent.ID)

		f.completeChild(t, awaited)

		assert.Equal(t, domain.RunStateQueued, f.read(t, parent.ID).Parent)
	})

	t.Run("SDK-092 two awaited children ending at once queue the parent", func(t *testing.T) {
		for range 10 {
			parent := f.newParent(t)
			var children [2]string
			for i := range children {
				children[i], _ = f.mustSpawn(t, parent.ID)
				f.startChild(t, children[i])
			}

			var codes [2]int
			wg := tasks.New(t)
			for i, child := range children {
				wg.Go(func() { codes[i] = f.call(t, child, "complete", `{}`).Code })
			}
			wg.Wait()

			require.Equal(t, [2]int{http.StatusOK, http.StatusOK}, codes)
			require.Equal(t, awaitedWrites{Parent: domain.RunStateQueued, Children: 2, Total: 2}, f.read(t, parent.ID))
		}
	})
}

// TestIntegration_SDKWaitRepair pins what the reaper's repair of a received wait may resume: the
// attempt that opened it, never a later one that happens to be waiting.
func TestIntegration_SDKWaitRepair(t *testing.T) {
	ctx := context.Background()
	f := newSpawnFixture(t, "")
	// start stamps a start on the run the way a claim does, with the database's clock.
	start := func(t *testing.T, runID string) {
		t.Helper()
		_, err := f.db.Pool.Exec(ctx, `UPDATE runs SET started_at = now() WHERE id = $1`, runID)
		require.NoError(t, err)
	}
	// receivedLongAgo opens a wait and marks it received a minute ago, as the repair requires.
	receivedLongAgo := func(t *testing.T) string {
		t.Helper()
		parent := f.newParent(t)
		start(t, parent.ID)
		f.mustWaitForEvent(t, parent.ID)
		trigger, err := f.q.GetEventTriggerByEventKeyForProject(ctx, "order:"+parent.ID, f.job.ProjectID)
		require.NoError(t, err)
		receivedAt := time.Now().Add(-time.Minute)
		require.NoError(t, f.q.UpdateEventTriggerStatusFrom(ctx, trigger.ID, domain.EventTriggerStatusWaiting,
			domain.EventTriggerStatusReceived, nil, &receivedAt, ""))
		return parent.ID
	}

	t.Run("SDK-092 a received wait whose run never resumed is repaired", func(t *testing.T) {
		parentID := receivedLongAgo(t)

		reapOnce(f.q)

		assert.Equal(t, domain.RunStateQueued, f.read(t, parentID).Parent)
	})

	t.Run("SDK-092 a wait an earlier attempt received does not resume a later one", func(t *testing.T) {
		parentID := receivedLongAgo(t)
		require.NoError(t, f.q.UpdateRunStatus(ctx, parentID, domain.RunStateWaiting, domain.RunStateQueued, nil))
		require.NoError(t, f.q.UpdateRunStatus(ctx, parentID, domain.RunStateQueued, domain.RunStateRunning, nil))
		start(t, parentID)
		require.NoError(t, f.q.UpdateRunStatus(ctx, parentID, domain.RunStateRunning, domain.RunStateWaiting, nil))

		reapOnce(f.q)

		assert.Equal(t, domain.RunStateWaiting, f.read(t, parentID).Parent)
	})

	// A snoozed run is waiting with no start and a wake time of its own.
	t.Run("SDK-092 a received wait does not cut a later snooze short", func(t *testing.T) {
		parentID := receivedLongAgo(t)
		require.NoError(t, f.q.UpdateRunStatus(ctx, parentID, domain.RunStateWaiting, domain.RunStateQueued, nil))
		require.NoError(t, f.q.UpdateRunStatus(ctx, parentID, domain.RunStateQueued, domain.RunStateRunning, nil))
		require.NoError(t, f.q.UpdateRunStatus(ctx, parentID, domain.RunStateRunning, domain.RunStateWaiting,
			map[string]any{"started_at": nil, "next_retry_at": time.Now().Add(time.Hour)}))

		reapOnce(f.q)

		assert.Equal(t, domain.RunStateWaiting, f.read(t, parentID).Parent)
	})
}
