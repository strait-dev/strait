//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTxTestPool opens a pool of maxConns connections on the shared test
// database, so a test can hold every connection and prove a second one is not
// taken behind its back.
func newTxTestPool(t *testing.T, maxConns int32) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(testDB.ConnStr)
	require.NoError(t, err)
	cfg.MaxConns = maxConns
	cfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// createTxProbeTable makes a one-column table for rows a test writes inside a
// transaction, and drops it when the test ends.
func createTxProbeTable(t *testing.T, name string) {
	t.Helper()
	ctx := context.Background()
	_, err := testDB.Pool.Exec(ctx, `CREATE TABLE `+name+` (id text PRIMARY KEY)`)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = testDB.Pool.Exec(context.Background(), `DROP TABLE IF EXISTS `+name) })
}

func probeRows(t *testing.T, table string) []string {
	t.Helper()
	rows, err := testDB.Pool.Query(context.Background(), `SELECT id FROM `+table+` ORDER BY id`)
	require.NoError(t, err)
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}

func TestDB032ContextCanceledMidTransaction(t *testing.T) {
	t.Run("DB-032 a canceled context rolls the transaction back and the connection is usable again", func(t *testing.T) {
		createTxProbeTable(t, "db032_probe")
		pool := newTxTestPool(t, 1)
		q := store.NewWithContextRouting(pool)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		err := q.WithTx(ctx, func(txCtx context.Context, db store.DBTX) error {
			if _, err := db.Exec(txCtx, `INSERT INTO db032_probe (id) VALUES ('written-before-cancel')`); err != nil {
				return err
			}
			cancel()
			_, err := db.Exec(txCtx, `SELECT pg_sleep(30)`)
			return err
		})
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)

		assert.Empty(t, probeRows(t, "db032_probe"), "nothing written by the canceled transaction is visible")

		// The only connection of the pool must come back usable: a new transaction on it works.
		usable, cancelUsable := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelUsable()
		require.NoError(t, store.WithTx(usable, pool, func(*store.Queries) error { return nil }))
		var one int
		require.NoError(t, pool.QueryRow(usable, `SELECT 1`).Scan(&one))
		assert.Equal(t, 1, one)
		assert.Zero(t, pool.Stat().AcquiredConns(), "no connection is left checked out")
	})
}

func TestDB033NestedTransactionIsASavepoint(t *testing.T) {
	t.Run("DB-033 a failed inner transaction rolls back to its savepoint and the outer one commits", func(t *testing.T) {
		createTxProbeTable(t, "db033_probe")
		// One connection: an inner call that took a second connection would wait on it forever.
		pool := newTxTestPool(t, 1)
		q := store.NewWithContextRouting(pool)
		boom := errors.New("inner failed")

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		err := q.WithTx(ctx, func(txCtx context.Context, db store.DBTX) error {
			if _, err := db.Exec(txCtx, `INSERT INTO db033_probe (id) VALUES ('outer')`); err != nil {
				return err
			}
			innerErr := q.WithTx(txCtx, func(innerCtx context.Context, innerDB store.DBTX) error {
				if _, err := innerDB.Exec(innerCtx, `INSERT INTO db033_probe (id) VALUES ('inner')`); err != nil {
					return err
				}
				return boom
			})
			require.ErrorIs(t, innerErr, boom, "the caller catches the inner failure")
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"outer"}, probeRows(t, "db033_probe"), "inner rows are gone, outer rows committed")
	})

	t.Run("DB-033 an inner transaction that succeeds commits with the outer one", func(t *testing.T) {
		createTxProbeTable(t, "db033_ok_probe")
		pool := newTxTestPool(t, 1)
		q := store.NewWithContextRouting(pool)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		require.NoError(t, q.WithTx(ctx, func(txCtx context.Context, db store.DBTX) error {
			if _, err := db.Exec(txCtx, `INSERT INTO db033_ok_probe (id) VALUES ('outer')`); err != nil {
				return err
			}
			return q.WithTx(txCtx, func(innerCtx context.Context, innerDB store.DBTX) error {
				_, err := innerDB.Exec(innerCtx, `INSERT INTO db033_ok_probe (id) VALUES ('inner')`)
				return err
			})
		}))
		assert.Equal(t, []string{"inner", "outer"}, probeRows(t, "db033_ok_probe"))
	})
}

func TestDB038GoroutineOutlivingTheTransaction(t *testing.T) {
	t.Run("DB-038 a goroutine that keeps the transaction context after commit gets a closed-transaction error, and ContextWithoutTx uses the pool", func(t *testing.T) {
		ctx := context.Background()
		mustClean(t, ctx)
		pool := newTxTestPool(t, 2)
		q := store.NewWithContextRouting(pool)

		job := baseJob(newID(), testutil.ID("project-db038"))
		var leaked context.Context
		//nolint:fatcontext // the test keeps the transaction context on purpose to use it after the transaction ends
		require.NoError(t, q.WithTx(ctx, func(txCtx context.Context, _ store.DBTX) error {
			leaked = txCtx
			return q.CreateJob(txCtx, job)
		}))

		var wg sync.WaitGroup
		var leakedErr, detachedErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, leakedErr = q.GetJob(leaked, job.ID)
		}()
		go func() {
			defer wg.Done()
			_, detachedErr = q.GetJob(store.ContextWithoutTx(leaked), job.ID)
		}()
		wg.Wait()

		require.ErrorIs(t, leakedErr, pgx.ErrTxClosed, "the closed transaction must not be reused silently")
		require.NoError(t, detachedErr, "the detached context reads the committed row through the pool")
	})
}

func TestDB039PoolOfOneNestedQuery(t *testing.T) {
	t.Run("DB-039 a store call inside a transaction on a pool of one uses the transaction connection", func(t *testing.T) {
		ctx := context.Background()
		mustClean(t, ctx)
		pool := newTxTestPool(t, 1)
		q := store.NewWithContextRouting(pool)

		job := baseJob(newID(), testutil.ID("project-db039"))
		bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		err := q.WithTx(bounded, func(txCtx context.Context, _ store.DBTX) error {
			if err := q.CreateJob(txCtx, job); err != nil {
				return err
			}
			// A second connection would wait for the one this transaction holds: a deadlock.
			got, err := q.GetJob(txCtx, job.ID)
			if err != nil {
				return err
			}
			assert.Equal(t, job.ID, got.ID, "the nested read sees the uncommitted row of its own transaction")
			return nil
		})
		require.NoError(t, err, "no deadlock and no deadline error")
	})
}

func TestDB043ChainAppendsSerializeOnTheHeadLock(t *testing.T) {
	ctx := context.Background()
	newEvent := func(project string, i int) *domain.AuditEvent {
		return &domain.AuditEvent{
			ProjectID:    project,
			ActorID:      "actor",
			ActorType:    "user",
			Action:       domain.AuditActionJobCreated,
			ResourceType: "job",
			ResourceID:   testutil.ID("job-" + project),
			Details:      json.RawMessage(`{"i":` + strconv.Itoa(i) + `}`),
		}
	}

	t.Run("DB-043 the second appender waits for the first to commit, then chains from the new head", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-db043-wait")
		q := mustStore(t)
		key, err := store.DeriveAuditSigningKey("db043-secret")
		require.NoError(t, err)
		q.SetAuditSigningKey(key)

		first, second := newEvent(project, 1), newEvent(project, 2)
		holding := make(chan struct{})
		release := make(chan struct{})
		firstDone := make(chan error, 1)
		go func() {
			firstDone <- q.WithTxQueries(ctx, func(txQ *store.Queries) error {
				if err := txQ.AppendAuditEvents(ctx, first); err != nil {
					return err
				}
				close(holding)
				<-release
				return nil
			})
		}()
		<-holding

		secondDone := make(chan error, 1)
		go func() { secondDone <- q.AppendAuditEvents(ctx, second) }()

		select {
		case err := <-secondDone:
			t.Fatalf("the second append finished while the first transaction held the head lock: %v", err)
		case <-time.After(400 * time.Millisecond):
		}

		close(release)
		require.NoError(t, <-firstDone)
		require.NoError(t, <-secondDone)

		assert.Equal(t, first.EntryHash, second.PreviousHash, "the second entry chains from the head the first one wrote")
		verified, err := q.VerifyAuditChain(ctx, project)
		require.NoError(t, err)
		assert.True(t, verified.Valid)
		assert.Equal(t, 2, verified.EventsChecked, "the chain has no gap and no duplicate")
	})

	t.Run("DB-043 concurrent appenders produce one dense chain", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-db043-dense")
		q := mustStore(t)
		key, err := store.DeriveAuditSigningKey("db043-dense-secret")
		require.NoError(t, err)
		q.SetAuditSigningKey(key)

		const writers = 12
		var wg sync.WaitGroup
		errs := make(chan error, writers)
		for i := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- q.AppendAuditEvents(ctx, newEvent(project, i))
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}

		verified, err := q.VerifyAuditChain(ctx, project)
		require.NoError(t, err)
		assert.True(t, verified.Valid, "every entry chains from the previous one")
		assert.Equal(t, writers, verified.EventsChecked)
	})

	t.Run("DB-043 a lock timeout while the head is held gives a typed error and no hang", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-db043-timeout")
		q := mustStore(t)
		key, err := store.DeriveAuditSigningKey("db043-timeout-secret")
		require.NoError(t, err)
		q.SetAuditSigningKey(key)

		holding := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseHolder := func() { releaseOnce.Do(func() { close(release) }) }
		// The holder keeps the head lock until released, so a failed assertion must still release it.
		t.Cleanup(releaseHolder)
		holderDone := make(chan error, 1)
		go func() {
			holderDone <- q.WithTxQueries(ctx, func(txQ *store.Queries) error {
				if err := txQ.AppendAuditEvents(ctx, newEvent(project, 1)); err != nil {
					close(holding)
					return err
				}
				close(holding)
				<-release
				return nil
			})
		}()
		<-holding

		// This pool sets no lock_timeout, so the append bounds its own wait and
		// gives up with a typed error. The product bound is shortened here, after
		// checking what it is.
		bound := store.SetRecordHeadLockTimeoutForTest("500ms")
		t.Cleanup(func() { store.SetRecordHeadLockTimeoutForTest(bound) })
		require.Equal(t, "20s", bound)
		started := time.Now()
		appendErr := q.AppendAuditEvents(ctx, newEvent(project, 2))
		elapsed := time.Since(started)

		require.Error(t, appendErr)
		require.ErrorIs(t, store.ClassifyDBError(appendErr), store.ErrLockTimeout)
		assert.Less(t, elapsed, 45*time.Second, "the append gives up instead of hanging")

		releaseHolder()
		require.NoError(t, <-holderDone)
		verified, err := q.VerifyAuditChain(ctx, project)
		require.NoError(t, err)
		assert.True(t, verified.Valid)
		assert.Equal(t, 1, verified.EventsChecked, "the timed out append wrote nothing")
	})
}

func TestDB044BootstrapIsOneUnit(t *testing.T) {
	t.Run("DB-044 a failure on the third row leaves none of the earlier rows", func(t *testing.T) {
		ctx := context.Background()
		mustClean(t, ctx)
		q := mustStore(t)

		projectID := testutil.ID("project-db044")
		wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: new(projectID)})
		stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
		step := testutil.MustCreateWorkflowStep(t, ctx, q, wf.ID, &testutil.WorkflowStepOpts{JobID: new(stepJob.ID), StepRef: new("only-step")})

		run := testutil.BuildWorkflowRun(wf.ID, &testutil.WorkflowRunOpts{ProjectID: new(projectID)})
		okRow := testutil.BuildWorkflowStepRun(run.ID, step.ID, &testutil.WorkflowStepRunOpts{StepRef: new("first")})
		dupID := testutil.BuildWorkflowStepRun(run.ID, step.ID, &testutil.WorkflowStepRunOpts{StepRef: new("second")})
		// The third row reuses the second row's primary key, so its insert fails after two rows were written.
		clash := testutil.BuildWorkflowStepRun(run.ID, step.ID, &testutil.WorkflowStepRunOpts{ID: new(dupID.ID), StepRef: new("third")})

		err := q.CreateWorkflowRunBootstrap(ctx, run, []domain.WorkflowStepRun{*okRow, *dupID, *clash}, time.Now().UTC(), 0)
		require.Error(t, err)
		require.ErrorContains(t, err, "create workflow step run bootstrap third")

		_, getErr := q.GetWorkflowRun(ctx, run.ID)
		require.ErrorIs(t, getErr, store.ErrWorkflowRunNotFound, "the run row is rolled back with its step rows")
		var steps int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM workflow_step_runs WHERE workflow_run_id = $1`, run.ID).Scan(&steps))
		assert.Zero(t, steps)
	})

	t.Run("DB-044 a bootstrap that succeeds writes the run and every step row", func(t *testing.T) {
		ctx := context.Background()
		mustClean(t, ctx)
		q := mustStore(t)

		projectID := testutil.ID("project-db044-ok")
		wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: new(projectID)})
		stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
		step := testutil.MustCreateWorkflowStep(t, ctx, q, wf.ID, &testutil.WorkflowStepOpts{JobID: new(stepJob.ID), StepRef: new("only-step")})
		run := testutil.BuildWorkflowRun(wf.ID, &testutil.WorkflowRunOpts{ProjectID: new(projectID)})
		rows := []domain.WorkflowStepRun{
			*testutil.BuildWorkflowStepRun(run.ID, step.ID, &testutil.WorkflowStepRunOpts{StepRef: new("a")}),
			*testutil.BuildWorkflowStepRun(run.ID, step.ID, &testutil.WorkflowStepRunOpts{StepRef: new("b")}),
		}

		require.NoError(t, q.CreateWorkflowRunBootstrap(ctx, run, rows, time.Now().UTC(), 0))

		got, err := q.GetWorkflowRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.WfStatusRunning, got.Status)
		var steps int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM workflow_step_runs WHERE workflow_run_id = $1`, run.ID).Scan(&steps))
		assert.Equal(t, 2, steps)
	})
}

// raiseSerializationFailure ends the transaction on ctx the way PostgreSQL ends
// one that lost a serialization race.
func raiseSerializationFailure(ctx context.Context) error {
	tx, ok := store.TxFromContext(ctx)
	if !ok {
		return errors.New("no transaction on context")
	}
	_, err := tx.Exec(ctx, `DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = 'serialization_failure'; END $$`)
	return err
}

func insertProbe(ctx context.Context, table, id string) error {
	tx, ok := store.TxFromContext(ctx)
	if !ok {
		return errors.New("no transaction on context")
	}
	_, err := tx.Exec(ctx, `INSERT INTO `+table+` (id) VALUES ($1)`, id)
	return err
}

func TestDB041TransactionConflicts(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)

	t.Run("DB-041 a deadlock victim is run again and both transactions commit once", func(t *testing.T) {
		createTxProbeTable(t, "db041_deadlock")
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO db041_deadlock (id) VALUES ('left'), ('right')`)
		require.NoError(t, err)

		var holding sync.WaitGroup
		holding.Add(2)
		var attempts atomic.Int32
		lockInOrder := func(marker, first, second string) error {
			var once sync.Once
			return q.RunInTx(ctx, func(txCtx context.Context, _ *store.Queries) error {
				attempts.Add(1)
				// Only the first attempt waits for the other side, so the pair
				// deadlocks once and the retry runs alone.
				arrive := func() { once.Do(holding.Done) }
				defer arrive()
				tx, ok := store.TxFromContext(txCtx)
				if !ok {
					return errors.New("no transaction on context")
				}
				if err := insertProbe(txCtx, "db041_deadlock", marker); err != nil {
					return err
				}
				if _, err := tx.Exec(txCtx, `UPDATE db041_deadlock SET id = id WHERE id = $1`, first); err != nil {
					return err
				}
				arrive()
				holding.Wait()
				_, err := tx.Exec(txCtx, `UPDATE db041_deadlock SET id = id WHERE id = $1`, second)
				return err
			})
		}

		var oneErr, twoErr error
		var wg conc.WaitGroup
		wg.Go(func() { oneErr = lockInOrder("one", "left", "right") })
		wg.Go(func() { twoErr = lockInOrder("two", "right", "left") })
		wg.Wait()

		require.NoError(t, oneErr)
		require.NoError(t, twoErr)
		assert.Equal(t, int32(3), attempts.Load(), "one of the two runs a second time")
		assert.Equal(t, []string{"left", "one", "right", "two"}, probeRows(t, "db041_deadlock"))
	})

	t.Run("DB-041 a conflict that persists is a typed Conflict with no partial write", func(t *testing.T) {
		createTxProbeTable(t, "db041_persistent")
		runs := 0

		err := q.RunInTx(ctx, func(txCtx context.Context, _ *store.Queries) error {
			runs++
			if err := insertProbe(txCtx, "db041_persistent", "lost"); err != nil {
				return err
			}
			return raiseSerializationFailure(txCtx)
		})

		require.ErrorIs(t, err, store.ErrTxConflict)
		var conflict *store.TxConflictError
		require.ErrorAs(t, err, &conflict)
		assert.Equal(t, 4, conflict.Attempts)
		assert.Equal(t, 4, runs)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		assert.Equal(t, "40001", pgErr.Code)
		assert.Empty(t, probeRows(t, "db041_persistent"))
	})

	t.Run("DB-041 any other error is returned after one run", func(t *testing.T) {
		createTxProbeTable(t, "db041_other")
		runs := 0

		err := q.RunInTx(ctx, func(txCtx context.Context, _ *store.Queries) error {
			runs++
			if err := insertProbe(txCtx, "db041_other", "twice"); err != nil {
				return err
			}
			return insertProbe(txCtx, "db041_other", "twice")
		})

		require.Error(t, err)
		require.NotErrorIs(t, err, store.ErrTxConflict)
		assert.Equal(t, 1, runs)
		assert.Empty(t, probeRows(t, "db041_other"))
	})

	t.Run("DB-041 only the outer transaction retries", func(t *testing.T) {
		outer, inner := 0, 0

		err := q.RunInTx(ctx, func(txCtx context.Context, tq *store.Queries) error {
			outer++
			return tq.RunInTx(txCtx, func(nestedCtx context.Context, _ *store.Queries) error {
				inner++
				return raiseSerializationFailure(nestedCtx)
			})
		})

		require.ErrorIs(t, err, store.ErrTxConflict)
		assert.Equal(t, 4, outer)
		assert.Equal(t, 4, inner)
	})
}
