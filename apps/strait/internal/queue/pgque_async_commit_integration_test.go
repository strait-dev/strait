//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestClaimCommitsThatWaitForTheDisk is the contract of the commits of a claim: the receive that handed out a
// batch and the claim itself are durable, and the tick, the ack and an empty receive are not waited for. A deferred
// trigger reads the setting each transaction commits with.
func TestClaimCommitsThatWaitForTheDisk(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-claim-durable"))
	pq := mustPgQueQueue(t)
	require.NoError(t, pq.PrepareRouteForJob(ctx, job))
	for range 3 {
		require.NoError(t, pq.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}))
	}

	exec := func(sql string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, sql)
		require.NoError(t, err)
	}
	drop := func(ctx context.Context) error {
		_, err := testDB.Pool.Exec(ctx, `
			DROP TRIGGER IF EXISTS zz_commit ON pgque.tick;
			DROP TRIGGER IF EXISTS zz_commit ON pgque.subscription;
			DROP TRIGGER IF EXISTS zz_commit ON runs;
			DROP FUNCTION IF EXISTS claim_commit_seen();
			DROP TABLE IF EXISTS claim_commits`)
		return err
	}
	t.Cleanup(func() { assert.NoError(t, drop(context.Background())) })
	exec(`CREATE TABLE claim_commits (id bigserial, txid bigint, what text, setting text)`)
	exec(`CREATE FUNCTION claim_commit_seen() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
		BEGIN
			INSERT INTO public.claim_commits (txid, what, setting) VALUES (txid_current(),
				CASE TG_TABLE_NAME WHEN 'tick' THEN 'tick' WHEN 'subscription' THEN
					CASE WHEN (to_jsonb(NEW)->>'sub_batch') IS NULL THEN 'ack' ELSE 'receive' END ELSE 'claim' END,
				current_setting('synchronous_commit'));
			RETURN NULL;
		END $$`)
	exec(`CREATE CONSTRAINT TRIGGER zz_commit AFTER INSERT ON pgque.tick DEFERRABLE INITIALLY DEFERRED
		FOR EACH ROW EXECUTE FUNCTION claim_commit_seen()`)
	exec(`CREATE CONSTRAINT TRIGGER zz_commit AFTER UPDATE ON pgque.subscription DEFERRABLE INITIALLY DEFERRED
		FOR EACH ROW EXECUTE FUNCTION claim_commit_seen()`)
	exec(`CREATE CONSTRAINT TRIGGER zz_commit AFTER UPDATE ON runs DEFERRABLE INITIALLY DEFERRED
		FOR EACH ROW EXECUTE FUNCTION claim_commit_seen()`)

	settings := func() map[string]string {
		t.Helper()
		rows, err := testDB.Pool.Query(ctx, `SELECT what, setting FROM claim_commits ORDER BY id`)
		require.NoError(t, err)
		defer rows.Close()
		seen := map[string]string{}
		for rows.Next() {
			var what, setting string
			require.NoError(t, rows.Scan(&what, &setting))
			if was, ok := seen[what]; ok {
				require.Equal(t, was, setting, "every %s commits alike", what)
			}
			seen[what] = setting
		}
		require.NoError(t, rows.Err())
		return seen
	}

	claimed, err := pq.DequeueN(ctx, 10)
	require.NoError(t, err)
	require.Len(t, claimed, 3)
	assert.Equal(t, map[string]string{"tick": "off", "receive": "on", "claim": "on", "ack": "off"}, settings())

	exec(`TRUNCATE claim_commits`)
	claimed, err = pq.DequeueN(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, claimed)
	seen := settings()
	assert.NotContains(t, seen, "claim")
	assert.Equal(t, "off", seen["tick"])
	assert.Subset(t, map[string]string{"tick": "off", "receive": "off", "ack": "off"}, seen,
		"a claim that finds nothing waits for no disk write")
	var after string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&after))
	assert.Equal(t, "on", after, "the setting ends with the transaction")
}

// TestClaimSurvivesALostAck kills the database right after a claim. The ack that had not reached the disk is gone and
// its batch is handed out again: no claimed run is claimed twice, and none that waits is lost.
func TestClaimSurvivesALostAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	db := testutil.StartAsyncCrashDB(t, ctx, "../../migrations")
	st := store.New(db.Pool)
	project := testutil.ID("project-lost-ack")
	job := mustCreateJob(t, ctx, st, project)
	config := queue.PgQueConfig{TickInterval: time.Hour, ConsumerName: "lost-ack-" + newID(), NackDelay: time.Millisecond}
	newQueue := func() *queue.PgQueQueue {
		return queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool), config)
	}
	enqueue := func(q *queue.PgQueQueue, n int) []string {
		t.Helper()
		return lo.Times(n, func(int) string {
			run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: project}
			require.NoError(t, q.Enqueue(ctx, run))
			return run.ID
		})
	}
	activeBatches := func() (n int) {
		t.Helper()
		require.NoError(t, db.Pool.QueryRow(ctx, `
			SELECT count(*) FROM pgque.subscription s JOIN pgque.consumer c ON c.co_id = s.sub_consumer
			WHERE c.co_name = $1 AND s.sub_batch IS NOT NULL`, config.ConsumerName).Scan(&n))
		return n
	}
	ids := func(runs []domain.JobRun) []string {
		return lo.Map(runs, func(run domain.JobRun, _ int) string { return run.ID })
	}

	q := newQueue()
	require.NoError(t, q.PrepareRouteForJob(ctx, job))
	first := enqueue(q, 5)
	claimed, err := q.DequeueN(ctx, 10)
	require.NoError(t, err)
	require.ElementsMatch(t, first, ids(claimed))
	require.Zero(t, activeBatches(), "the batch was acked while the server was up")

	db.Crash(t, ctx)
	require.Equal(t, 1, activeBatches(), "the ack had not reached the disk")

	q = newQueue()
	second := enqueue(q, 5)
	var again []string
	require.Eventually(t, func() bool {
		runs, err := q.DequeueN(ctx, 10)
		require.NoError(t, err)
		again = append(again, ids(runs)...)
		return len(again) >= len(second)
	}, 20*time.Second, 10*time.Millisecond)
	assert.ElementsMatch(t, second, again, "only the runs that were not claimed before the crash")
	var claimedTwice int
	require.NoError(t, db.Pool.QueryRow(ctx,
		`SELECT count(*) FROM (SELECT run_id FROM run_attempts GROUP BY run_id HAVING count(*) > 1) t`).Scan(&claimedTwice))
	assert.Zero(t, claimedTwice)
}
