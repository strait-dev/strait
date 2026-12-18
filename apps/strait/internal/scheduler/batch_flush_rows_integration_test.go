//go:build integration

package scheduler_test

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
)

// bufferItems buffers n items of one batch, whose payloads are their numbers, and returns their ids.
func bufferItems(t *testing.T, ctx context.Context, st *store.Queries, job *domain.Job, n int) []string {
	t.Helper()
	ids := make([]string, n)
	require.NoError(t, st.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		for i := range ids {
			item := &domain.BatchBufferItem{JobID: job.ID, ProjectID: job.ProjectID, BatchKey: "customer", Payload: json.RawMessage(strconv.Itoa(i))}
			if err := store.New(tx).InsertBatchBufferItem(txCtx, item); err != nil {
				return err
			}
			ids[i] = item.ID
		}
		return nil
	}))
	return ids
}

// batchPayloads returns the items each run of a job carries, oldest run first.
func batchPayloads(t *testing.T, ctx context.Context, jobID string) [][]int {
	t.Helper()
	rows, err := getTestDB(t).Pool.Query(ctx, `SELECT id FROM runs WHERE definition_id = $1 ORDER BY created_at, id`, jobID)
	require.NoError(t, err)
	var ids []string
	for rows.Next() {
		var id pgtype.UUID
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id.String())
	}
	require.NoError(t, rows.Err())
	out := make([][]int, len(ids))
	for i, id := range ids {
		run, err := intTestStore(t).GetRun(ctx, id)
		require.NoError(t, err)
		var body struct {
			Items []int `json:"items"`
		}
		require.NoError(t, json.Unmarshal(run.Payload, &body), "payload of run %s", id)
		out[i] = body.Items
	}
	return out
}

func TestIntegration_BatchFlush(t *testing.T) {
	setup := func(t *testing.T, windowSecs, maxSize int) (context.Context, *store.Queries, *domain.Job) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		t.Cleanup(cancel)
		intTestClean(t, ctx)
		st := intTestStore(t)
		return ctx, st, intCreateJob(t, ctx, st, testutil.ID("proj-batch-flush"), func(j *domain.Job) {
			j.BatchWindowSecs, j.BatchMaxSize = windowSecs, maxSize
		})
	}
	flush := func(t *testing.T, ctx context.Context, st *store.Queries) {
		t.Helper()
		require.NoError(t, scheduler.NewBatchFlusher(st, intTestQueue(t), time.Second).Job().RunOnce(ctx))
	}

	t.Run("TRIG-090 a full batch makes one run before its window ends", func(t *testing.T) {
		ctx, st, job := setup(t, 3600, 3)
		bufferItems(t, ctx, st, job, 2)
		flush(t, ctx, st)
		require.Empty(t, batchPayloads(t, ctx, job.ID), "a batch one item short waits for its window")
		require.Equal(t, 2, bufferedItems(t, ctx, job.ID))

		bufferItems(t, ctx, st, job, 1)
		flush(t, ctx, st)

		runs := batchPayloads(t, ctx, job.ID)
		require.Len(t, runs, 1)
		assert.Len(t, runs[0], 3)
		assert.Zero(t, bufferedItems(t, ctx, job.ID))
	})

	t.Run("TRIG-093 items whose run exists already are dropped and make no second run", func(t *testing.T) {
		ctx, st, job := setup(t, 3600, 3)
		ids := bufferItems(t, ctx, st, job, 3)
		existing := &domain.JobRun{
			ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID, Payload: json.RawMessage(`{"items":[0,1,2]}`),
			IdempotencyKey: "batch:" + job.ID + ":customer:" + ids[0] + ":" + ids[2],
		}
		require.NoError(t, intTestQueue(t).Enqueue(ctx, existing))

		flush(t, ctx, st)

		assert.Zero(t, bufferedItems(t, ctx, job.ID), "the drain committed")
		assert.Equal(t, 1, intCount(t, ctx, `SELECT count(*) FROM runs WHERE definition_id = $1 AND id = $2`, job.ID, existing.ID))
		assert.Len(t, batchPayloads(t, ctx, job.ID), 1)
	})

	t.Run("TRIG-150 the items of a run are the oldest first, and a batch over its size keeps the newest", func(t *testing.T) {
		ctx, st, job := setup(t, 3600, 10)
		bufferItems(t, ctx, st, job, 15)
		// Item 0 was stored first and is now the newest, so neither the table nor the ids give the order.
		_, err := getTestDB(t).Pool.Exec(ctx, `
			UPDATE batch_buffer SET created_at = now() - (payload::text::int * interval '1 second') WHERE job_id = $1`, job.ID)
		require.NoError(t, err)

		flush(t, ctx, st)

		assert.Equal(t, [][]int{{14, 13, 12, 11, 10, 9, 8, 7, 6, 5}}, batchPayloads(t, ctx, job.ID))
		assert.Equal(t, 5, bufferedItems(t, ctx, job.ID))
	})
}
