//go:build integration

package queue_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// roundTripTracer records each statement sent on its own and each batch.
type roundTripTracer struct {
	mu      sync.Mutex
	queries []string
	batches [][]string
}

func (r *roundTripTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queries = append(r.queries, data.SQL)
	return ctx
}

func (r *roundTripTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (r *roundTripTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	statements := make([]string, 0, data.Batch.Len())
	for _, queued := range data.Batch.QueuedQueries {
		statements = append(statements, queued.SQL)
	}
	r.batches = append(r.batches, statements)
	return ctx
}

func (r *roundTripTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (r *roundTripTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func (r *roundTripTracer) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queries, r.batches = nil, nil
}

func (r *roundTripTracer) seen() (queries []string, batches [][]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.queries...), append([][]string(nil), r.batches...)
}

// httpQueueName is the PgQue queue of the HTTP route.
func httpQueueName() string {
	sum := sha256.Sum256([]byte("http"))
	return "stq_" + hex.EncodeToString(sum[:16])
}

func TestClaimBatchIsOneRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, mustStore(t), testutil.ID("project-claim-round-trips"))

	config, err := pgxpool.ParseConfig(testDB.ConnStr)
	require.NoError(t, err)
	tracer := &roundTripTracer{}
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	pq := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
		TickInterval:  time.Hour,
		ConsumerName:  "round-trips-" + newID(),
		ReceiveWindow: 100,
	})
	require.NoError(t, pq.PrepareRouteForJob(ctx, job))

	const runs = 25
	for range runs {
		require.NoError(t, pq.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}))
	}
	require.NoError(t, pq.ForceTick(ctx, "http"))
	tracer.reset()

	claimed, err := pq.DequeueN(ctx, runs)
	require.NoError(t, err)
	require.Len(t, claimed, runs)

	queries, batches := tracer.seen()
	// The receive and the lag read are a batch of their own, in their own transaction, so that the
	// tick before them is committed first. Every other batch is the claim.
	var claims [][]string
	for _, batch := range batches {
		if strings.Contains(batch[0], "queue_receive(") {
			continue
		}
		claims = append(claims, batch)
	}
	require.Len(t, claims, 1, "one batch claims every run")
	assert.Contains(t, strings.Join(claims[0], "\n"), "UPDATE runs r SET")
	for _, sql := range queries {
		assert.True(t, strings.Contains(sql, "pgque.") || strings.Contains(sql, "queue_receive(") ||
			strings.Contains(sql, "queue_force_tick("),
			"only PgQue calls are sent outside the claim batch: %s", sql)
	}
	assert.Less(t, len(queries), 6, "the calls around the claim do not grow with the batch")
}

func TestSendTickAndReadAreSeparateTransactions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, mustStore(t), testutil.ID("project-claim-txids"))
	pq := mustPgQueQueue(t)
	require.NoError(t, pq.PrepareRouteForJob(ctx, job))

	first := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, pq.Enqueue(ctx, first))
	require.NoError(t, pq.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}))
	require.NoError(t, pq.ForceTick(ctx, "http"))
	// Claiming one of the two leaves the PgQue batch open, so the subscription
	// row still carries the transaction that read it.
	claimed, err := pq.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Len(t, claimed, 1)

	var queueID int32
	var events string
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT queue_id, queue_data_pfx FROM pgque.queue WHERE queue_name = $1`, httpQueueName()).
		Scan(&queueID, &events))
	var sent string
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT ev_txid::text FROM `+events+` WHERE ev_data LIKE '%' || $1 || '%'`, first.ID).Scan(&sent))
	var ticked, read string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT t.xmin::text, s.xmin::text
		FROM pgque.subscription s
		JOIN pgque.tick t ON t.tick_queue = s.sub_queue AND t.tick_id = s.sub_next_tick
		WHERE s.sub_queue = $1 AND s.sub_batch IS NOT NULL`, queueID).Scan(&ticked, &read))

	assert.NotEqual(t, sent, ticked, "send and tick")
	assert.NotEqual(t, ticked, read, "tick and read")
	assert.NotEqual(t, sent, read, "send and read")
}

// TestEmptyClaimReceivesAndReadsLagInOneBatch is the contract of an idle poll: a claim that finds
// no events sends its tick, then one batch with the receive and the lag read, and nothing else.
func TestEmptyClaimReceivesAndReadsLagInOneBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, mustStore(t), testutil.ID("project-claim-empty"))

	config, err := pgxpool.ParseConfig(testDB.ConnStr)
	require.NoError(t, err)
	tracer := &roundTripTracer{}
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	pq := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
		TickInterval: time.Hour,
		ConsumerName: "empty-claim-" + newID(),
	})
	require.NoError(t, pq.PrepareRouteForJob(ctx, job))
	tracer.reset()

	claimed, err := pq.DequeueN(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, claimed)

	queries, batches := tracer.seen()
	require.Len(t, batches, 1, "the receive and the lag read are one batch")
	require.Len(t, batches[0], 2)
	assert.Contains(t, batches[0][0], "queue_receive(")
	assert.Contains(t, batches[0][1], "pgque.tick")
	for _, sql := range queries {
		assert.NotContains(t, sql, "pgque.tick", "no lag read of its own: %s", sql)
	}
}
