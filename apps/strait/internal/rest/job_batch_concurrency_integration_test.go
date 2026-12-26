//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func batchJobItem(projectID, slug string) string {
	return `{"project_id":"` + projectID + `","name":"` + slug + `","slug":"` + slug + `","endpoint_url":"https://example.com/hook"}`
}

func decodeBatch(t *testing.T, rec *httptest.ResponseRecorder) jobBatchAnswer {
	t.Helper()
	var resp BatchCreateJobsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp), rec.Body.String())
	var batch jobBatchAnswer
	for _, result := range resp.Results {
		if result.Error != nil {
			batch.Errors = append(batch.Errors, jobBatchFailure{Index: result.Index, Message: result.Error.Message})
			continue
		}
		require.NotNil(t, result.Job, rec.Body.String())
		batch.Created = append(batch.Created, *result.Job)
	}
	return batch
}

// jobBatchAnswer is the answer of a bulk create, with the jobs that were made apart from the items that were refused.
type jobBatchAnswer struct {
	Created []Job
	Errors  []jobBatchFailure
}

type jobBatchFailure struct {
	Index   int
	Message string
}

// TestConcurrentBatchesWithTheSameSlugs sends two full batches with the same
// slugs in opposite orders at once. Each item holds its slug until the batch
// commits, so batches that insert in the order of their requests deadlock once
// per item.
func TestConcurrentBatchesWithTheSameSlugs(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	projectID := testutil.ID("batch-concurrent")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-batch-concurrent", Name: "concurrent"}))

	// A slow insert keeps the two batches inside their transactions together.
	_, err := api.db.Pool.Exec(ctx, `
		CREATE FUNCTION batch_slow_job() RETURNS trigger LANGUAGE plpgsql
		AS 'BEGIN PERFORM pg_sleep(0.005); RETURN NEW; END';
		CREATE TRIGGER batch_slow_job BEFORE INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION batch_slow_job()`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := api.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS batch_slow_job() CASCADE`)
		require.NoError(t, err)
	})

	items := make([]string, 0, maxBatchSize)
	for i := range maxBatchSize {
		items = append(items, batchJobItem(projectID, fmt.Sprintf("same-%02d", i)))
	}
	reversed := slices.Clone(items)
	slices.Reverse(reversed)

	logs := captureRunsLogs(t)
	records := make([]*httptest.ResponseRecorder, 2)
	started := time.Now()
	wg := tasks.New(t)
	for i, batch := range [][]string{items, reversed} {
		wg.Go(func() {
			records[i] = api.internal(http.MethodPost, "/v2/jobs/bulk-create", projectID, `{"jobs":[`+strings.Join(batch, ",")+`]}`)
		})
	}
	wg.Wait()
	elapsed := time.Since(started)

	t.Run("REST-236 batches with the same slugs in opposite orders do not deadlock", func(t *testing.T) {
		assert.Less(t, elapsed, 5*time.Second)
		created, refused := 0, 0
		for _, rec := range records {
			resp := decodeBatch(t, rec)
			created += len(resp.Created)
			refused += len(resp.Errors)
			for _, itemErr := range resp.Errors {
				assert.Contains(t, itemErr.Message, "already exists")
			}
		}
		assert.Equal(t, maxBatchSize, created)
		assert.Equal(t, maxBatchSize, refused)
		assert.Equal(t, maxBatchSize, api.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1`, projectID))
		assert.Equal(t, maxBatchSize, api.count(t, `SELECT count(DISTINCT slug) FROM jobs WHERE project_id = $1`, projectID))
		assert.NotContains(t, logs.String(), "40P01")
		assert.NotContains(t, logs.String(), "deadlock")
	})
}

// TestBatchResultsAreReplayedOnlyWhenTheItemsFailedThemselves pins what an
// idempotency key keeps of a batch with item errors: a refusal of an item is its
// result, a failure of the server is not.
func TestBatchResultsAreReplayedOnlyWhenTheItemsFailedThemselves(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	// A response is kept for replay only when the store can encrypt it.
	scoped := appRoleScopedPool(t, api.db)
	st := store.NewWithContextRouting(scoped)
	st.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	api.srv = NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, api.db),
		TxPool: scoped,
	})
	closeOnCleanup(t, api.srv)

	projectID := testutil.ID("batch-replay")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-batch-replay", Name: "replay"}))

	send := func(key string, slugs ...string) *httptest.ResponseRecorder {
		items := make([]string, 0, len(slugs))
		for _, slug := range slugs {
			items = append(items, batchJobItem(projectID, slug))
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/jobs/bulk-create",
			strings.NewReader(`{"jobs":[`+strings.Join(items, ",")+`]}`))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		rec := httptest.NewRecorder()
		publicidtest.Customer(api.srv).ServeHTTP(rec, req)
		return rec
	}
	breakInsert := func(t *testing.T, slug, errcode string) (restore func()) {
		t.Helper()
		_, err := api.db.Pool.Exec(ctx, `
			CREATE FUNCTION batch_fail_job() RETURNS trigger LANGUAGE plpgsql
			AS 'BEGIN RAISE EXCEPTION ''secret internal detail'' USING ERRCODE = '`+"'"+errcode+"'"+`'; END';
			CREATE TRIGGER batch_fail_job BEFORE INSERT ON jobs FOR EACH ROW
			WHEN (NEW.slug = '`+slug+`') EXECUTE FUNCTION batch_fail_job()`)
		require.NoError(t, err)
		return func() {
			_, err := api.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS batch_fail_job() CASCADE`)
			require.NoError(t, err)
		}
	}
	slugsOf := func(resp jobBatchAnswer) []string {
		out := []string{}
		for _, job := range resp.Created {
			out = append(out, job.Slug)
		}
		return out
	}

	for _, tt := range []struct {
		name, errcode, slug, message string
	}{
		{"REST-237 a failure of the server is not replayed", "XX000", "broken", `^internal error \(request id .+\)$`},
		{"REST-239 a deadlock victim is told to retry", "40P01", "victim", `^the request conflicted with a concurrent write; retry it \(request id .+\)$`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			restore := breakInsert(t, tt.slug, tt.errcode)
			rec := send("key-"+tt.slug, tt.slug, "beside-"+tt.slug)
			restore()
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			first := decodeBatch(t, rec)
			require.Len(t, first.Errors, 1)
			assert.Regexp(t, tt.message, first.Errors[0].Message)

			again := send("key-"+tt.slug, tt.slug, "beside-"+tt.slug)

			require.Equal(t, http.StatusOK, again.Code, again.Body.String())
			assert.Empty(t, again.Header().Get("Idempotency-Replayed"))
			resp := decodeBatch(t, again)
			assert.Equal(t, []string{tt.slug}, slugsOf(resp))
			require.Len(t, resp.Errors, 1)
			assert.Contains(t, resp.Errors[0].Message, "already exists")
		})
	}

	t.Run("REST-238 a refused item is part of the replayed result", func(t *testing.T) {
		require.Equal(t, http.StatusOK, send("key-seed", "taken").Code)
		first := send("key-refused", "taken", "fresh")
		require.Equal(t, http.StatusOK, first.Code, first.Body.String())

		again := send("key-refused", "taken", "fresh")

		assert.Equal(t, "true", again.Header().Get("Idempotency-Replayed"))
		assert.JSONEq(t, first.Body.String(), again.Body.String())
	})
}
