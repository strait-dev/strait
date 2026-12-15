//go:build integration

package api

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcache "strait/internal/cache"
	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
)

// recordingPublisher keeps what the cache bus published.
type recordingPublisher struct {
	pubsub.Publisher
	mu       sync.Mutex
	messages []string
}

func (p *recordingPublisher) Publish(_ context.Context, _ string, data []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, string(data))
	return nil
}

func (p *recordingPublisher) invalidations(jobID string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, message := range p.messages {
		if strings.Contains(message, `"namespace":"`+workerJobCacheNamespace+`"`) && strings.Contains(message, jobID) {
			n++
		}
	}
	return n
}

// TestBatchCreateStoresWhatSingleCreateStores sends one body to the single and to
// the batch route and compares the two jobs: every stored column, the version row
// and what the server did besides storing.
func TestBatchCreateStoresWhatSingleCreateStores(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	publisher := &recordingPublisher{}
	exporter := clickhouse.NewExporter(&clickhouse.Client{}, clickhouse.ExporterConfig{
		Enabled: true, BatchSize: 100, FlushInterval: time.Hour,
	}, nil)
	scoped := appRoleScopedPool(t, api.db)
	srv := NewServer(ServerDeps{
		Config:     &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:      store.NewWithContextRouting(scoped),
		Queue:      newTriggerLimitPgQueQueue(t, api.db),
		TxPool:     scoped,
		CacheBus:   straitcache.NewBus(publisher, straitcache.BusConfig{}),
		Encryptor:  roundTripEncryptor{},
		CHExporter: exporter,
	})
	closeOnCleanup(t, srv)
	api.srv = srv

	projectID := testutil.ID("batch-parity")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-batch-parity", Name: "parity"}))
	group := &domain.JobGroup{ID: uuid.Must(uuid.NewV7()).String(), ProjectID: projectID, Name: "g", Slug: "g"}
	scope := testutil.AccessProjectScope(projectID)
	require.NoError(t, api.admin.CreateJobGroup(ctx, scope, group))
	env := &domain.Environment{ID: uuid.Must(uuid.NewV7()).String(), ProjectID: projectID, Name: "dev", Slug: "dev"}
	require.NoError(t, api.admin.CreateEnvironment(ctx, scope, env))

	body := map[string]any{
		"project_id": projectID, "group_id": group.ID, "name": "parity", "description": "every field",
		"cron": "*/5 * * * *", "payload_schema": map[string]any{"type": "object"}, "tags": map[string]string{"team": "a"},
		"endpoint_url": "https://example.com/hook", "endpoint_signing_secret": "0123456789abcdef0123456789abcdef",
		"fallback_endpoint_url": "https://example.com/fallback", "max_attempts": 7, "timeout_secs": 120,
		"max_concurrency": 4, "max_concurrency_per_key": 2, "execution_window_cron": "* 9-17 * * *",
		"timezone": "Europe/Lisbon", "rate_limit_max": 10, "rate_limit_window_secs": 60, "dedup_window_secs": 30,
		"run_ttl_secs": 600, "retry_strategy": "custom", "retry_delays_secs": []int{1, 2, 3},
		"retry_policy":     map[string]any{"max_attempts": 4},
		"run_timeout_secs": 3600, "retry_priority_boost": 3, "environment_id": env.ID, "version_policy": "pin",
		"default_run_metadata": map[string]string{"k": "v"}, "result_schema": map[string]any{"type": "object"},
		"cron_overlap_policy": "skip", "batch_window_secs": 15, "batch_max_size": 25, "execution_mode": "http",
		"enabled": false, "queue_name": "slow", "poison_pill_threshold": 5,
	}
	// A field added to the request must be added here. The two left out cannot
	// be sent with the rest: webhook_secret is an alias of the signing secret
	// and a debounce window excludes a batch window.
	for field := range reflect.TypeFor[CreateJobRequest]().Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "slug" || name == "webhook_secret" || name == "debounce_window_secs" {
			continue
		}
		require.Contains(t, body, name, "the parity body must set every field of the request")
	}
	encode := func(slug string) string {
		item := map[string]any{"slug": slug}
		maps.Copy(item, body)
		out, err := json.Marshal(item)
		require.NoError(t, err)
		return string(out)
	}

	rec := api.internal(http.MethodPost, "/v1/jobs", projectID, encode("parity-single"))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var single domain.Job
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &single))

	rec = api.internal(http.MethodPost, "/v1/jobs/batch", projectID, `{"jobs":[`+encode("parity-batch")+`]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var batch BatchCreateJobsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &batch))
	require.Len(t, batch.Created, 1, rec.Body.String())
	batched := batch.Created[0]

	row := func(t *testing.T, query, id string) map[string]any {
		t.Helper()
		var raw []byte
		require.NoError(t, api.db.Pool.QueryRow(ctx, query, id).Scan(&raw))
		var out map[string]any
		require.NoError(t, json.Unmarshal(raw, &out))
		for _, own := range []string{"id", "job_id", "slug", "version_id", "created_at", "updated_at"} {
			delete(out, own)
		}
		return out
	}

	t.Run("REST-234 the batch route stores the job the single route stores", func(t *testing.T) {
		stored := row(t, `SELECT to_jsonb(j) FROM jobs j WHERE id = $1`, batched.ID)
		testutil.AssertEqual(t, stored, row(t, `SELECT to_jsonb(j) FROM jobs j WHERE id = $1`, single.ID))
		assert.Equal(t, false, stored["enabled"])
		testutil.AssertEqual(t,
			row(t, `SELECT to_jsonb(v) FROM job_versions v WHERE job_id = $1`, batched.ID),
			row(t, `SELECT to_jsonb(v) FROM job_versions v WHERE job_id = $1`, single.ID))
	})

	t.Run("REST-291 both routes export job metadata and invalidate no cache for a new job", func(t *testing.T) {
		exported := map[string]int{}
		for _, record := range exporter.PendingSnapshot() {
			if metadata, ok := record.(clickhouse.JobMetadataRecord); ok {
				exported[metadata.JobID]++
			}
		}
		for _, job := range []domain.Job{single, batched} {
			assert.Zero(t, publisher.invalidations(job.ID), "cache invalidation of %s", job.Slug)
			assert.Equal(t, 1, exported[job.ID], "job metadata of %s", job.Slug)
		}
	})
}
