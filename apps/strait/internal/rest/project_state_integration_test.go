//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcache "strait/internal/cache"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
)

// busWire delivers every published cache bus message to the registries
// subscribed to it, as Redis would, without Redis.
type busWire struct {
	pubsub.Publisher
	subscribers []*straitcache.Registry
}

func (w *busWire) Publish(ctx context.Context, _ string, data []byte) error {
	for _, registry := range w.subscribers {
		registry.Handle(ctx, data)
	}
	return nil
}

// Three API nodes share one database. Each has answered for the project before
// it is suspended through the first one.
func TestSuspendedProjectIsRefusedByEveryNode(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	projectID := testutil.ID("suspended-everywhere")
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-suspended-everywhere", Name: "p"}))
	job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})

	wire := &busWire{}
	node := func(connected bool) *Server {
		registry := straitcache.NewRegistry(straitcache.RegistryConfig{})
		if connected {
			wire.subscribers = append(wire.subscribers, registry)
		}
		srv := NewServer(ServerDeps{
			Config:        &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
			Store:         st,
			Queue:         newTriggerLimitPgQueQueue(t, db),
			TxPool:        appRoleScopedPool(t, db),
			CacheRegistry: registry,
			CacheBus:      straitcache.NewBus(wire, straitcache.BusConfig{Origin: registry.Origin()}),
		})
		closeOnCleanup(t, srv)
		return srv
	}
	suspending, connected, cutOff := node(true), node(true), node(false)

	send := func(srv *Server, method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		publicidtest.Customer(srv).ServeHTTP(rec, req)
		return rec
	}
	trigger := func(srv *Server) int {
		return send(srv, http.MethodPost, "/v2/jobs/"+job.ID+"/trigger", `{"payload":{"n":1}}`).Code
	}

	for _, srv := range []*Server{suspending, connected, cutOff} {
		require.Equal(t, http.StatusCreated, trigger(srv), "warming a node")
	}

	suspendedAt := time.Now()
	rec := send(suspending, http.MethodPost, "/v2/instance/projects/"+projectID+"/suspend", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	t.Run("PROJ-014 the node that suspended refuses at once", func(t *testing.T) {
		assert.Equal(t, http.StatusForbidden, trigger(suspending))
	})
	t.Run("PROJ-014 a node on the cache bus refuses at once", func(t *testing.T) {
		assert.Equal(t, http.StatusForbidden, trigger(connected))
	})
	t.Run("PROJ-014 a node the invalidation never reaches refuses within the bound", func(t *testing.T) {
		require.Eventually(t, func() bool { return trigger(cutOff) == http.StatusForbidden },
			projectStateMaxAge+time.Second, 100*time.Millisecond)
		assert.Less(t, time.Since(suspendedAt), projectStateMaxAge+time.Second)
	})

	t.Run("PROJ-014 a resumed project is accepted again", func(t *testing.T) {
		rec := send(suspending, http.MethodPost, "/v2/instance/projects/"+projectID+"/resume", "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, http.StatusCreated, trigger(suspending))
		assert.Equal(t, http.StatusCreated, trigger(connected))
		require.Eventually(t, func() bool { return trigger(cutOff) == http.StatusCreated },
			projectStateMaxAge+time.Second, 100*time.Millisecond)
	})
}
