//go:build integration

package store_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// enqueueRows counts what enqueuing one run writes.
type enqueueRows struct{ Runs, Outbox, ReadyEvents int }

func readEnqueueRows(t *testing.T, ctx context.Context, jobID string) enqueueRows {
	t.Helper()
	var rows enqueueRows
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM runs WHERE definition_id = $1),
		       (SELECT count(*) FROM event_outbox o JOIN runs r ON r.id::text = o.aggregate_id
		        WHERE r.definition_id = $1),
		       (SELECT count(*) FROM strait_pgque_ready_events e JOIN runs r ON r.id = e.run_id
		        WHERE r.definition_id = $1)`, jobID).Scan(&rows.Runs, &rows.Outbox, &rows.ReadyEvents))
	return rows
}

// requireNoRowsFor asserts that nothing names the run, including rows whose run
// row is gone, which a join on runs would miss.
func requireNoRowsFor(t *testing.T, ctx context.Context, runID string) {
	t.Helper()
	var runs, outbox, ready int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM runs WHERE id = $1::uuid),
		       (SELECT count(*) FROM event_outbox WHERE aggregate_id = $1::text),
		       (SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = $1::uuid)`,
		runID).Scan(&runs, &outbox, &ready))
	require.Zero(t, runs, "run rows")
	require.Zero(t, outbox, "outbox rows")
	require.Zero(t, ready, "ready events")
}

func claimsRun(t *testing.T, ctx context.Context, pq *queue.PgQueQueue, runID string) {
	t.Helper()
	require.Eventually(t, func() bool {
		claimed, err := pq.DequeueN(ctx, 10)
		if err != nil {
			return false
		}
		for _, run := range claimed {
			if run.ID == runID {
				return true
			}
		}
		return false
	}, 15*time.Second, 20*time.Millisecond, "the ready event carries the run")
}

func TestRunAndReadyEventShareATransaction(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("DB-028 the run and its ready event appear together at commit", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-db028"))
		pq := stQueue(t)
		require.NoError(t, pq.PrepareRouteForJob(ctx, job))

		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, pq.EnqueueInTx(ctx, tx, run))
		requireNoRowsFor(t, ctx, run.ID)

		require.NoError(t, tx.Commit(ctx))

		assert.Equal(t, enqueueRows{Runs: 1, Outbox: 1, ReadyEvents: 1}, readEnqueueRows(t, ctx, job.ID))
		claimsRun(t, ctx, pq, run.ID)
	})

	t.Run("DB-030 a failure after the ready event rolls everything back and the key is free", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-db030"))
		pq := stQueue(t)
		require.NoError(t, pq.PrepareRouteForJob(ctx, job))
		boom := errors.New("fails after the ready event")

		failed := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, IdempotencyKey: "db030"}
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		err = func() error {
			defer func() { _ = tx.Rollback(ctx) }()
			if err := pq.EnqueueInTx(ctx, tx, failed); err != nil {
				return err
			}
			return boom
		}()
		require.ErrorIs(t, err, boom)
		requireNoRowsFor(t, ctx, failed.ID)

		retry := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, IdempotencyKey: "db030"}
		require.NoError(t, pq.Enqueue(ctx, retry))
		assert.Equal(t, enqueueRows{Runs: 1, Outbox: 1, ReadyEvents: 1}, readEnqueueRows(t, ctx, job.ID))
		claimsRun(t, ctx, pq, retry.ID)
	})

	t.Run("RUNS-017 a failed outbox write leaves no run, key or ready event", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-017"))
		pq := stQueue(t)
		require.NoError(t, pq.PrepareRouteForJob(ctx, job))
		_, err := testDB.Pool.Exec(ctx, `
			CREATE FUNCTION runs017_refuse() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RAISE EXCEPTION 'outbox write refused'; END $$;
			CREATE TRIGGER runs017_refuse BEFORE INSERT ON event_outbox
			FOR EACH ROW WHEN (NEW.topic = 'run.created') EXECUTE FUNCTION runs017_refuse()`)
		require.NoError(t, err)
		drop := func() {
			_, _ = testDB.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS runs017_refuse() CASCADE`)
		}
		t.Cleanup(drop)

		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, IdempotencyKey: "runs017"}
		require.ErrorContains(t, pq.Enqueue(ctx, run), "outbox write refused")
		requireNoRowsFor(t, ctx, run.ID)

		drop()
		retry := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, IdempotencyKey: "runs017"}
		require.NoError(t, pq.Enqueue(ctx, retry), "the key was not taken")
	})
}

// commitCutter is a TCP proxy to PostgreSQL that drops one connection at its
// next commit, before the server gets the commit or before the client gets the
// answer.
type commitCutter struct {
	listener net.Listener
	target   string
	armed    atomic.Int32

	mu    sync.Mutex
	conns []net.Conn
	wg    *tasks.Group
}

const (
	cutCommitRequest int32 = iota + 1
	cutCommitReply
)

func newCommitCutter(t *testing.T, target string) *commitCutter {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	c := &commitCutter{listener: listener, target: target, wg: tasks.New(t)}
	c.wg.Go(c.accept)
	t.Cleanup(func() {
		_ = listener.Close()
		c.mu.Lock()
		for _, conn := range c.conns {
			_ = conn.Close()
		}
		c.mu.Unlock()
		c.wg.Wait()
	})
	return c
}

func (c *commitCutter) accept() {
	for {
		client, err := c.listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", c.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		c.mu.Lock()
		c.conns = append(c.conns, client, server)
		c.mu.Unlock()
		c.pipe(client, server)
	}
}

func (c *commitCutter) pipe(client, server net.Conn) {
	var dropReply atomic.Bool
	closeBoth := func() {
		_ = client.Close()
		_ = server.Close()
	}
	c.wg.Go(func() {
		defer closeBoth()
		buf := make([]byte, 32<<10)
		for {
			n, err := client.Read(buf)
			if err != nil {
				return
			}
			if bytes.Contains(buf[:n], []byte("commit\x00")) {
				switch c.armed.Swap(0) {
				case cutCommitRequest:
					return
				case cutCommitReply:
					dropReply.Store(true)
				}
			}
			if _, err := server.Write(buf[:n]); err != nil {
				return
			}
		}
	})
	c.wg.Go(func() {
		defer closeBoth()
		buf := make([]byte, 32<<10)
		for {
			n, err := server.Read(buf)
			// The server has answered, so the commit is durable.
			if err != nil || dropReply.Load() {
				return
			}
			if _, err := client.Write(buf[:n]); err != nil {
				return
			}
		}
	})
}

func TestRunEnqueueWhenTheConnectionDropsAtCommit(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	cases := []struct {
		name      string
		cut       int32
		committed bool
	}{
		{name: "DB-031 a commit lost on the way writes nothing", cut: cutCommitRequest},
		{name: "DB-031 a lost commit answer leaves one run that the retry finds", cut: cutCommitReply, committed: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mustClean(t, ctx)
			job := mustCreateJob(t, ctx, q, testutil.ID("project-db031"))

			config, err := pgxpool.ParseConfig(testDB.ConnStr)
			require.NoError(t, err)
			cutter := newCommitCutter(t, net.JoinHostPort(config.ConnConfig.Host, strconv.Itoa(int(config.ConnConfig.Port))))
			address, ok := cutter.listener.Addr().(*net.TCPAddr)
			require.True(t, ok)
			config.ConnConfig.Host = "127.0.0.1"
			config.ConnConfig.Port = uint16(address.Port) //nolint:gosec // a TCP port fits
			config.ConnConfig.Fallbacks = nil
			pool, err := pgxpool.NewWithConfig(ctx, config)
			require.NoError(t, err)
			t.Cleanup(pool.Close)

			pq := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
				TickInterval:  10 * time.Millisecond,
				ConsumerName:  "db031-" + newID(),
				ReceiveWindow: 100,
			})
			require.NoError(t, pq.PrepareRouteForJob(ctx, job))
			enqueue := func() (*domain.JobRun, error) {
				run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, IdempotencyKey: "db031"}
				return run, pq.Enqueue(ctx, run)
			}

			cutter.armed.Store(tc.cut)
			first, err := enqueue()
			require.Error(t, err)
			require.ErrorIs(t, store.ClassifyDBError(err), store.ErrDBUnavailable)
			require.Zero(t, cutter.armed.Load(), "the proxy cut the commit")

			second, err := enqueue()
			if tc.committed {
				require.ErrorIs(t, err, domain.ErrIdempotencyConflict)
				found, err := q.GetRunByIdempotencyKey(ctx, job.ID, "db031")
				require.NoError(t, err)
				require.NotNil(t, found)
				assert.Equal(t, first.ID, found.ID)
			} else {
				require.NoError(t, err)
				requireNoRowsFor(t, ctx, first.ID)
				assert.NotEqual(t, first.ID, second.ID)
			}
			assert.Equal(t, enqueueRows{Runs: 1, Outbox: 1, ReadyEvents: 1}, readEnqueueRows(t, ctx, job.ID))
		})
	}
}
