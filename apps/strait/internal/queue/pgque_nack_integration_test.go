//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type pgQueReturnedRow struct {
	EventID int64
	Retry   int32
	Data    string
	Reason  string
}

func pgQueReturnedRows(t *testing.T, ctx context.Context, query, queueName string) []pgQueReturnedRow {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, query, queueName)
	require.NoError(t, err)
	got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pgQueReturnedRow])
	require.NoError(t, err)
	return got
}

// TestPgQueNackManyMatchesNack pins RUNS-185: nack_many is Strait's addition to
// the vendored PgQue SQL, and each event it is given must end where pgque.nack
// would put it, so a run held back by a limit stays deliverable.
func TestPgQueNackManyMatchesNack(t *testing.T) {
	ctx := context.Background()
	queueName, consumer := "nack_many_"+newID(), "nack-many"
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	exec(`SELECT pgque.create_queue($1)`, queueName)
	t.Cleanup(func() {
		_, _ = testDB.Pool.Exec(context.Background(), `SELECT pgque.drop_queue($1, true)`, queueName)
	})
	exec(`SELECT pgque.register_consumer($1, $2)`, queueName, consumer)
	exec(`SELECT pgque.set_queue_config($1, 'max_retries', '1')`, queueName)
	exec(`SELECT pgque.send_batch($1, 'run.ready', $2::text[])`, queueName, []string{"first", "second", "third"})

	receive := func() (batchID int64, ids []int64) {
		t.Helper()
		exec(`SELECT pgque.force_next_tick($1)`, queueName)
		exec(`SELECT pgque.ticker($1)`, queueName)
		rows, err := testDB.Pool.Query(ctx,
			`SELECT msg_id, batch_id FROM pgque.receive($1, $2, 100) ORDER BY msg_id`, queueName, consumer)
		require.NoError(t, err)
		var id int64
		_, err = pgx.ForEachRow(rows, []any{&id, &batchID}, func() error {
			ids = append(ids, id)
			return nil
		})
		require.NoError(t, err)
		return batchID, ids
	}
	nackMany := func(batchID int64, ids []int64) (found int, err error) {
		err = testDB.Pool.QueryRow(ctx,
			`SELECT pgque.nack_many($1, $2, '0 seconds', 'not claimable')`, batchID, ids).Scan(&found)
		return found, err
	}
	const retryRows = `
		SELECT r.ev_id, r.ev_retry, r.ev_data, ''
		FROM pgque.retry_queue r JOIN pgque.queue q ON q.queue_id = r.ev_queue
		WHERE q.queue_name = $1 ORDER BY r.ev_id`
	const deadRows = `
		SELECT d.ev_id, COALESCE(d.ev_retry, 0), d.ev_data, d.dl_reason
		FROM pgque.dead_letter d JOIN pgque.queue q ON q.queue_id = d.dl_queue_id
		WHERE q.queue_name = $1 ORDER BY d.ev_id`

	batchID, ids := receive()
	require.Len(t, ids, 3)
	found, err := nackMany(batchID, []int64{ids[0], ids[1], ids[0], ids[2] + 1000})
	require.NoError(t, err)
	assert.Equal(t, 2, found, "ids the batch does not hold are not counted, and none twice")
	found, err = nackMany(batchID, ids[:2])
	require.NoError(t, err)
	assert.Equal(t, 2, found)
	assert.Equal(t, []pgQueReturnedRow{
		{EventID: ids[0], Retry: 1, Data: "first"},
		{EventID: ids[1], Retry: 1, Data: "second"},
	}, pgQueReturnedRows(t, ctx, retryRows, queueName), "a repeated call adds nothing")
	exec(`SELECT pgque.ack($1)`, batchID)

	_, err = nackMany(batchID, ids)
	require.ErrorContains(t, err, "batch not found")

	// The two events come back having used their one retry, so the next return
	// is the last.
	exec(`SELECT pgque.maint_retry_events()`)
	redelivered, again := receive()
	require.Equal(t, ids[:2], again)
	found, err = nackMany(redelivered, again)
	require.NoError(t, err)
	assert.Equal(t, 2, found)
	assert.Empty(t, pgQueReturnedRows(t, ctx, retryRows, queueName))
	assert.Equal(t, []pgQueReturnedRow{
		{EventID: ids[0], Retry: 1, Data: "first", Reason: "not claimable"},
		{EventID: ids[1], Retry: 1, Data: "second", Reason: "not claimable"},
	}, pgQueReturnedRows(t, ctx, deadRows, queueName))
}

// TestPgQueDequeueReturnsUnclaimableBatchTogether pins RUNS-185: a batch that
// yields no claim, and whose runs are not parked, is returned whole in a number
// of round trips that does not grow with the batch, and is claimed later.
func TestPgQueDequeueReturnsUnclaimableBatchTogether(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, mustStore(t), testutil.ID("returned-batch"))

	counter := &testutil.RoundTrips{}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	config := queue.PgQueConfig{ConsumerName: "returned-batch-" + newID(), TickInterval: time.Hour, NackDelay: time.Millisecond}
	producer := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), config)
	consumer := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), config)
	otherProject := testutil.ID("returned-batch-other")

	// The first dequeue creates the queue and registers the consumer.
	first, err := consumer.DequeueN(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, first)
	for range 40 {
		require.NoError(t, producer.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Priority: 1}))
	}
	require.NoError(t, producer.ForceTick(ctx, "http"))

	// A claim for another project can take none of them.
	counter.Reset()
	claimed, err := consumer.DequeueNByProject(ctx, 10, otherProject)
	require.NoError(t, err)
	require.Empty(t, claimed)
	assert.Equal(t, 40, returnedEvents(t, ctx))
	assert.Less(t, counter.Count(), int64(16), "returning 40 events is one statement, not 40")

	for {
		var moved int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT pgque.maint_retry_events()`).Scan(&moved))
		if moved == 0 {
			break
		}
	}
	require.NoError(t, producer.ForceTick(ctx, "http"))
	claimed, err = consumer.DequeueN(ctx, 10)
	require.NoError(t, err)
	assert.Len(t, claimed, 10, "the returned events come back")
}
