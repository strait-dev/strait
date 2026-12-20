//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
	"strait/internal/bigvalue/blobfake"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// largeAPI is a server under the application role with object storage.
type largeAPI struct {
	appRoleAPI

	s3      *blobfake.S3
	values  *bigvalue.Values
	project string
}

func newLargeAPI(t *testing.T) *largeAPI {
	t.Helper()
	base := newAppRoleAPI(t)
	a := &largeAPI{appRoleAPI: base, s3: blobfake.New(), project: testutil.ID("large-trigger")}
	objects, err := bigvalue.NewS3Objects(a.s3, bigvalue.S3Options{Bucket: "values"})
	require.NoError(t, err)
	scoped, ok := base.srv.txPool.(*store.ScopedPool)
	require.True(t, ok)
	a.values, err = bigvalue.New(scoped, objects, bigvalue.Options{})
	require.NoError(t, err)
	queries, ok := base.srv.store.(*store.Queries)
	require.True(t, ok)
	// The stored answer of an idempotent request is encrypted.
	queries.SetSecretEncryptionKey("large-trigger-encryption-key-000")
	a.srv = NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, MaxBulkTriggerItems: 500},
		Store:  queries, Queue: base.srv.queue, TxPool: scoped, Values: a.values,
	})
	closeOnCleanup(t, a.srv)
	require.NoError(t, a.admin.CreateProject(t.Context(), &domain.Project{ID: a.project, OrgID: "org-large", Name: "large"}))
	return a
}

func (a *largeAPI) job(t *testing.T, change func(*domain.Job)) *domain.Job {
	t.Helper()
	slug := "large-" + domain.NewIDString()
	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &a.project, Slug: &slug})
	if change != nil {
		change(job)
	}
	require.NoError(t, a.admin.CreateJob(t.Context(), job))
	return job
}

func (a *largeAPI) key(t *testing.T, environmentID string, scopes ...string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"project_id": a.project, "name": domain.NewIDString(), "environment_id": environmentID, "expires_in_days": 1, "scopes": scopes,
	})
	require.NoError(t, err)
	return answered[CreateAPIKeyResponse](t, a.internal(http.MethodPost, "/v2/api-keys", a.project, string(body)), http.StatusCreated).Key
}

func (a *largeAPI) withKey(key, method, path, body string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	publicidtest.Customer(a.srv).ServeHTTP(rec, req)
	return rec
}

func (a *largeAPI) runsOf(t *testing.T, job *domain.Job) int {
	t.Helper()
	return a.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID)
}

// sweep deletes every value that no run has, as the sweep does a day after its upload, and returns how many
// values are left.
func (a *largeAPI) sweep(t *testing.T) int {
	t.Helper()
	_, err := a.db.Pool.Exec(t.Context(), `UPDATE big_values SET upload_ends_at = now() - interval '1 second',
		sweep_after = CASE WHEN sweep_after IS NOT NULL THEN now() - interval '1 second' END`)
	require.NoError(t, err)
	admin, err := bigvalue.New(store.NewScopedPool(a.db.Pool, a.db.Pool, false), mustObjects(t, a.s3), bigvalue.Options{})
	require.NoError(t, err)
	_, err = admin.Sweep(t.Context(), 100)
	require.NoError(t, err)
	return len(a.s3.Names())
}

func mustObjects(t *testing.T, client *blobfake.S3) bigvalue.Objects {
	t.Helper()
	objects, err := bigvalue.NewS3Objects(client, bigvalue.S3Options{Bucket: "values"})
	require.NoError(t, err)
	return objects
}

type triggerAnswer struct {
	ID             string `json:"id"`
	IdempotencyHit bool   `json:"idempotency_hit"`
}

func TestLargeTriggerIntegration(t *testing.T) {
	a := newLargeAPI(t)
	key := a.key(t, "", domain.PermissionJobsTrigger, domain.PermissionRunsRead)
	large := payloadOf(domain.InlineValueLimit + 1)
	body := `{"payload":` + large + `}`
	trigger := func(job *domain.Job, body string, headers ...string) *httptest.ResponseRecorder {
		return a.withKey(key, http.MethodPost, "/v2/jobs/"+job.ID+"/trigger", body, headers...)
	}

	t.Run("RUNS-006 the run keeps the reference and gives the payload back", func(t *testing.T) {
		job := a.job(t, nil)
		run := answered[triggerAnswer](t, trigger(job, body), http.StatusCreated)

		stored, err := a.admin.GetRun(t.Context(), run.ID)
		require.NoError(t, err)
		require.NotNil(t, stored.PayloadRef)
		assert.Empty(t, stored.Payload)
		view := answered[domain.JobRun](t, a.withKey(key, http.MethodGet, "/v2/runs/"+run.ID, ""), http.StatusOK)
		require.NotNil(t, view.PayloadRef)
		assert.EqualValues(t, len(large), view.PayloadRef.Size)
		download := a.withKey(key, http.MethodGet, "/v2/runs/"+run.ID+"/payload", "")
		require.Equal(t, http.StatusOK, download.Code, download.Body.String())
		assert.Equal(t, large, download.Body.String())
		assert.Equal(t, 1, a.sweep(t), "the run keeps its value")
	})

	t.Run("RUNS-029 a repeat with the same key answers the first run and leaves no second value", func(t *testing.T) {
		job := a.job(t, nil)
		before := len(a.s3.Names())
		first := answered[triggerAnswer](t, trigger(job, body, "Idempotency-Key", "large-key"), http.StatusCreated)
		again := answered[triggerAnswer](t, trigger(job, body, "Idempotency-Key", "large-key"), http.StatusCreated)
		assert.Equal(t, first.ID, again.ID)
		assert.Equal(t, 1, a.runsOf(t, job))
		assert.Equal(t, before+1, len(a.s3.Names()))
		other := trigger(job, `{"payload":`+payloadOf(domain.InlineValueLimit+2)+`}`, "Idempotency-Key", "large-key")
		assert.Equal(t, http.StatusUnprocessableEntity, other.Code, "the same key with another payload is refused, as for a small one")
		assert.Equal(t, 1, a.runsOf(t, job))
		assert.Equal(t, before+1, a.sweep(t))
	})

	t.Run("RUNS-040 the same payload inside the dedup window answers the first run", func(t *testing.T) {
		job := a.job(t, func(j *domain.Job) { j.DedupWindowSecs = 300 })
		first := answered[triggerAnswer](t, trigger(job, body), http.StatusCreated)
		again := answered[triggerAnswer](t, trigger(job, `{"tags":{"a":"b"},"payload":`+large+`}`), http.StatusCreated)
		assert.Equal(t, first.ID, again.ID)
		other := answered[triggerAnswer](t, trigger(job, `{"payload":`+payloadOf(domain.InlineValueLimit+2)+`}`), http.StatusCreated)
		assert.NotEqual(t, first.ID, other.ID)
	})

	t.Run("RUNS-006 storage that is down leaves no run", func(t *testing.T) {
		job := a.job(t, nil)
		a.s3.Fail(errors.New("storage is down"))
		rec := trigger(job, body, "Idempotency-Key", "down")
		a.s3.Fail(nil)
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
		assert.NotEmpty(t, rec.Header().Get("Retry-After"))
		assert.Zero(t, a.runsOf(t, job))

		answered[triggerAnswer](t, trigger(job, body, "Idempotency-Key", "down"), http.StatusCreated)
		assert.Equal(t, 1, a.runsOf(t, job), "the retry makes the run")
	})

	t.Run("RUNS-006 a crash between the upload and the insert leaves a value that is swept", func(t *testing.T) {
		left := a.sweep(t)
		_, err := a.values.Save(t.Context(), store.RunValueOwner(a.project, domain.NewIDString()), []byte(large))
		require.NoError(t, err)
		require.Len(t, a.s3.Names(), left+1)
		assert.Equal(t, left, a.sweep(t))
	})

	t.Run("RUNS-006 a trigger refused in its transaction leaves a value that is swept", func(t *testing.T) {
		left := a.sweep(t)
		job := a.job(t, nil)
		queue := a.srv.queue
		a.srv.queue = &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error { return errors.New("no queue") }}
		rec := trigger(job, body)
		a.srv.queue = queue
		assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
		assert.Len(t, a.s3.Names(), left+1)
		assert.Zero(t, a.runsOf(t, job))
		assert.Equal(t, left, a.sweep(t))
	})

	t.Run("RUNS-006 a bulk trigger stores its large items", func(t *testing.T) {
		job := a.job(t, nil)
		before := a.sweep(t)
		rec := a.withKey(key, http.MethodPost, "/v2/jobs/"+job.ID+"/bulk-trigger",
			`{"items":[{"payload":{"n":1}},`+body+`,{"idempotency_key":"b","payload":`+large+`}]}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, 3, a.runsOf(t, job))
		assert.Equal(t, 2, a.count(t, `SELECT count(*) FROM runs r JOIN big_value_refs b ON b.owner_id::text = r.id::text
			WHERE r.definition_id = $1 AND r.payload_ref IS NOT NULL AND r.payload IS NULL`, job.ID))
		assert.Equal(t, before+2, a.sweep(t))
	})

	t.Run("RUNS-006 a new payload of a reschedule takes the place of the stored one", func(t *testing.T) {
		job := a.job(t, nil)
		at := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		run := answered[triggerAnswer](t, trigger(job, `{"scheduled_at":"`+at+`","payload":`+large+`}`), http.StatusCreated)
		moved, err := a.admin.GetRun(t.Context(), run.ID)
		require.NoError(t, err)
		ref := moved.PayloadRef
		scope := testutil.AccessProjectScope(a.project)

		require.NoError(t, a.admin.RescheduleRun(t.Context(), scope, run.ID, time.Now().Add(2*time.Hour), nil))
		moved, err = a.admin.GetRun(t.Context(), run.ID)
		require.NoError(t, err)
		assert.Equal(t, ref, moved.PayloadRef)

		require.NoError(t, a.admin.RescheduleRun(t.Context(), scope, run.ID, time.Now().Add(2*time.Hour), json.RawMessage(`{"n":2}`)))
		moved, err = a.admin.GetRun(t.Context(), run.ID)
		require.NoError(t, err)
		assert.Nil(t, moved.PayloadRef)
		assert.JSONEq(t, `{"n":2}`, string(moved.Payload))
	})

	t.Run("WFL-056 a value of another project or environment is not found", func(t *testing.T) {
		environment := &domain.Environment{ID: domain.NewIDString(), ProjectID: a.project, Name: "Staging", Slug: "staging"}
		require.NoError(t, a.admin.CreateEnvironment(t.Context(), testutil.AccessProjectScope(a.project), environment))
		other := &domain.Environment{ID: domain.NewIDString(), ProjectID: a.project, Name: "Other", Slug: "other"}
		require.NoError(t, a.admin.CreateEnvironment(t.Context(), testutil.AccessProjectScope(a.project), other))
		job := a.job(t, func(j *domain.Job) { j.EnvironmentID = environment.ID })
		run := answered[triggerAnswer](t, trigger(job, body), http.StatusCreated)
		path := "/v2/runs/" + run.ID + "/payload"

		assert.Equal(t, http.StatusOK, a.withKey(a.key(t, environment.ID, domain.PermissionRunsRead), http.MethodGet, path, "").Code)
		assert.Equal(t, http.StatusNotFound, a.withKey(a.key(t, other.ID, domain.PermissionRunsRead), http.MethodGet, path, "").Code)
		assert.Equal(t, http.StatusForbidden, a.withKey(a.key(t, "", domain.PermissionJobsRead), http.MethodGet, path, "").Code)
		assert.Equal(t, http.StatusNotFound, a.internal(http.MethodGet, path, testutil.ID("another-project"), "").Code)
		assert.Equal(t, http.StatusUnauthorized, a.withKey("strait_nothing", http.MethodGet, path, "").Code)
	})
}
