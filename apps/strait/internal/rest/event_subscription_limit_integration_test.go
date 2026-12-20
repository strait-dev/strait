//go:build integration

package rest

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
)

// newSubscriptionLimitAPI is the application role API with the usage limits of
// raw, as USAGE_LIMITS spells them.
func newSubscriptionLimitAPI(t *testing.T, raw string) appRoleAPI {
	t.Helper()
	api := newAppRoleAPI(t)
	limits, err := usage.ParseLimits(raw)
	require.NoError(t, err)
	cfg, err := pgxpool.ParseConfig(api.db.ConnStr)
	require.NoError(t, err)
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE strait_app`)
		return err
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	scoped := store.NewScopedPool(pool, pool, false)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: scoped, Limits: limits})
	require.NoError(t, err)
	api.srv = NewServer(ServerDeps{
		Config:        &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:         store.NewWithContextRouting(scoped),
		Queue:         newTriggerLimitPgQueQueue(t, api.db),
		TxPool:        scoped,
		ResourceLimit: svc,
	})
	closeOnCleanup(t, api.srv)
	return api
}

// eventSubscriber creates event sources of one project and subscribes jobs to them.
type eventSubscriber struct {
	api       appRoleAPI
	projectID string
}

func (e eventSubscriber) source(t *testing.T, name string) string {
	t.Helper()
	rec := e.api.internal(http.MethodPost, "/v2/event-sources", e.projectID,
		`{"project_id":"`+e.projectID+`","name":"`+name+`"}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	return jsonField(t, rec.Body.String(), "id")
}

func (e eventSubscriber) job(t *testing.T) string {
	t.Helper()
	return testutil.MustCreateJob(t, context.Background(), e.api.admin, &testutil.JobOpts{ProjectID: &e.projectID}).ID
}

func (e eventSubscriber) subscribe(sourceID, jobID string) (int, string) {
	rec := e.api.internal(http.MethodPost, "/v2/event-triggers", e.projectID,
		`{"event_source_id":"`+sourceID+`","target":{"kind":"job","id":"`+jobID+`"}}`)
	return rec.Code, rec.Body.String()
}

func (e eventSubscriber) count(t *testing.T, sourceID string) int {
	t.Helper()
	return e.api.count(t, `SELECT count(*) FROM event_subscriptions WHERE source_id = $1`, sourceID)
}

// fill stores n subscriptions on the source directly, each for a target of its own.
func (e eventSubscriber) fill(t *testing.T, sourceID string, n int) {
	t.Helper()
	_, err := e.api.db.Pool.Exec(context.Background(), `
		INSERT INTO event_subscriptions (source_id, target_type, target_id)
		SELECT $1, 'job', uuidv7() FROM generate_series(1, $2)`, sourceID, n)
	require.NoError(t, err)
}

func TestTRIG084_SubscriptionsPerSourceAreCapped(t *testing.T) {
	api := newSubscriptionLimitAPI(t, `{"default":{"subscriptions_per_source":3}}`)
	subscriber := eventSubscriber{api: api, projectID: newAppProject(t, api, "sub-cap")}

	t.Run("TRIG-084 the create past the limit is a 409 that names it", func(t *testing.T) {
		sourceID := subscriber.source(t, "orders")
		for range 3 {
			code, body := subscriber.subscribe(sourceID, subscriber.job(t))
			require.Equal(t, http.StatusCreated, code, body)
		}

		code, body := subscriber.subscribe(sourceID, subscriber.job(t))

		require.Equal(t, http.StatusConflict, code, body)
		assert.Contains(t, body, `"code":"limit_exceeded"`)
		assert.Contains(t, body, "subscriptions_per_source")
		assert.Contains(t, body, `"limit":3`)
		assert.Equal(t, 3, subscriber.count(t, sourceID), "nothing is written")
	})

	t.Run("TRIG-084 the limit is of one source, not of the project", func(t *testing.T) {
		code, body := subscriber.subscribe(subscriber.source(t, "refunds"), subscriber.job(t))

		assert.Equal(t, http.StatusCreated, code, body)
	})

	t.Run("TRIG-084 concurrent creates at limit minus one store one", func(t *testing.T) {
		// The insert is held open, so that without the lock every create counts the
		// two committed rows before any of them commits.
		api.slowInsert(t, "event_subscriptions", "", 100*time.Millisecond)
		sourceID := subscriber.source(t, "race")
		subscriber.fill(t, sourceID, 2)
		jobs := make([]string, 6)
		for i := range jobs {
			jobs[i] = subscriber.job(t)
		}

		wg := tasks.New(t)
		var created, refused atomic.Int64
		for _, jobID := range jobs {
			wg.Go(func() {
				code, body := subscriber.subscribe(sourceID, jobID)
				switch code {
				case http.StatusCreated:
					created.Add(1)
				case http.StatusConflict:
					refused.Add(1)
				default:
					assert.Fail(t, "unexpected answer", "%d %s", code, body)
				}
			})
		}
		wg.Wait()

		assert.EqualValues(t, 1, created.Load())
		assert.EqualValues(t, 5, refused.Load())
		assert.Equal(t, 3, subscriber.count(t, sourceID))
	})
}

func TestTRIG084_SubscriptionsPerSourceHasADefaultAndAProjectOverride(t *testing.T) {
	t.Run("TRIG-084 with no limit configured a source takes 100", func(t *testing.T) {
		api := newSubscriptionLimitAPI(t, "")
		subscriber := eventSubscriber{api: api, projectID: newAppProject(t, api, "sub-default")}
		sourceID := subscriber.source(t, "orders")
		subscriber.fill(t, sourceID, 99)

		code, body := subscriber.subscribe(sourceID, subscriber.job(t))
		require.Equal(t, http.StatusCreated, code, body)

		code, body = subscriber.subscribe(sourceID, subscriber.job(t))
		require.Equal(t, http.StatusConflict, code, body)
		assert.Contains(t, body, `"limit":100`)
		assert.Equal(t, 100, subscriber.count(t, sourceID))
	})

	t.Run("TRIG-084 a project set to unlimited passes the default", func(t *testing.T) {
		projectID := testutil.ID("sub-unlimited")
		api := newSubscriptionLimitAPI(t, `{"projects":{"`+projectID+`":{"subscriptions_per_source":"unlimited"}}}`)
		require.Equal(t, projectID, newAppProject(t, api, "sub-unlimited"))
		subscriber := eventSubscriber{api: api, projectID: projectID}
		sourceID := subscriber.source(t, "orders")
		subscriber.fill(t, sourceID, 100)

		code, body := subscriber.subscribe(sourceID, subscriber.job(t))

		assert.Equal(t, http.StatusCreated, code, body)
	})
}
