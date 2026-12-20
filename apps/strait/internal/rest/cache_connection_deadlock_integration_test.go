//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
)

// firstLoad stops the first load of a cache before it asks for a connection.
type firstLoad struct {
	taken   atomic.Bool
	started chan struct{}
	resume  chan struct{}
}

func newFirstLoad() *firstLoad {
	return &firstLoad{started: make(chan struct{}), resume: make(chan struct{})}
}

func (f *firstLoad) hold(ctx context.Context) {
	if !f.taken.CompareAndSwap(false, true) {
		return
	}
	close(f.started)
	select {
	case <-f.resume:
	case <-ctx.Done():
	}
}

// A request that holds a connection never waits for a load another caller started, since
// that load may be waiting for a connection: with every connection held by such requests,
// neither would ever move.
func TestTriggersDoNotWaitForALoadThatNeedsTheirConnection(t *testing.T) {
	const poolSize = 4
	const bound = 10 * time.Second
	rig := newTriggerRig(t, poolSize, nil)
	srv, projectID, jobID := rig.srv, rig.projectID, rig.jobID
	// The first trigger sets the queue route up.
	require.Equal(t, http.StatusCreated, rig.trigger(""))
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)

	// A key with a rate limit of its own reads no quota before its transaction begins.
	const rawKey = "strait_holds_a_connection_key"
	setup := store.New(rig.db.Pool)
	require.NoError(t, setup.CreateAPIKey(t.Context(), &domain.APIKey{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: projectID, OrgID: "org-one-connection", Name: "limited",
		KeyHash: hashAPIKey(rawKey), KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.PermissionJobsTrigger},
	}))
	_, err = rig.db.Pool.Exec(t.Context(),
		`UPDATE api_keys SET rate_limit_requests = 100000, rate_limit_window_secs = 60 WHERE project_id = $1`, projectID)
	require.NoError(t, err)
	trigger := func(ctx context.Context) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/jobs/"+jobID+"/trigger", strings.NewReader(`{"payload":{"n":1}}`))
		req.Header.Set("Authorization", "Bearer "+rawKey)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		publicidtest.Customer(srv).ServeHTTP(rec, req)
		return rec
	}

	loadQuota, loadState := srv.quotaCache.loadFn, srv.projectStates.load
	loadJob := store.NewWithContextRouting(rig.pool).GetJob
	// Each entry empties one cache and returns a read of it by a caller with no transaction.
	caches := map[string]func(*firstLoad) func(context.Context) error{
		"quota": func(first *firstLoad) func(context.Context) error {
			srv.quotaCache = newQuotaCache(time.Minute, func(ctx context.Context, id string) (*store.ProjectQuota, error) {
				first.hold(ctx)
				return loadQuota(ctx, id)
			})
			return func(ctx context.Context) error {
				_, err := srv.quotaCache.Get(ctx, projectID)
				return err
			}
		},
		"project state": func(first *firstLoad) func(context.Context) error {
			srv.projectStates = newProjectStateCache(func(ctx context.Context, scope store.ProjectScope) (store.ProjectState, error) {
				first.hold(ctx)
				return loadState(ctx, scope)
			})
			return func(ctx context.Context) error {
				_, err := srv.projectStates.get(ctx, scope)
				return err
			}
		},
		"job": func(first *firstLoad) func(context.Context) error {
			srv.apiJobCache = newAPIJobCache(time.Minute, func(ctx context.Context, id string) (*domain.Job, error) {
				first.hold(ctx)
				return loadJob(ctx, id)
			})
			return func(ctx context.Context) error {
				_, err := srv.apiJobCache.Get(ctx, jobID)
				return err
			}
		},
		"job dependencies": func(first *firstLoad) func(context.Context) error {
			srv.jobDependencyCache = newJobDependencyCache(time.Minute)
			load := srv.jobDependencyLoader(scope)
			return func(ctx context.Context) error {
				_, err := srv.jobDependencyCache.List(ctx, triggerDependenciesKey(jobID),
					func(ctx context.Context, key jobDepsCacheKey) (straitcache.Versioned[[]domain.JobDependency], error) {
						first.hold(ctx)
						return load(ctx, key)
					})
				return err
			}
		},
	}
	for name, empty := range caches {
		t.Run("DUR-433 "+name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), bound)
			defer cancel()
			first := newFirstLoad()
			read := empty(first)

			var outside sync.WaitGroup
			var readErr error
			outside.Go(func() { readErr = read(ctx) })
			<-first.started

			triggers := make([]*httptest.ResponseRecorder, poolSize)
			var inside sync.WaitGroup
			for i := range triggers {
				inside.Go(func() { triggers[i] = trigger(ctx) })
			}
			answered := make(chan struct{})
			outside.Go(func() { inside.Wait(); close(answered) })
			// The load goes on once the triggers hold the pool, or need nothing of it.
			require.Eventually(t, func() bool {
				select {
				case <-answered:
					return true
				default:
					return rig.pool.Stat().AcquiredConns() == poolSize
				}
			}, bound, time.Millisecond)
			close(first.resume)
			outside.Wait()

			require.NoError(t, readErr, "the load that needed a connection")
			for i, rec := range triggers {
				assert.Equal(t, http.StatusCreated, rec.Code, "trigger %d: %s", i, rec.Body.String())
			}
		})
	}

	t.Run("DUR-433 what a trigger loads on its transaction is cached by its commit", func(t *testing.T) {
		for _, empty := range caches {
			empty(&firstLoad{started: make(chan struct{}), resume: closedChannel()})
		}

		rec := trigger(t.Context())

		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		_, quota := srv.quotaCache.inner.GetIfPresent(projectID)
		_, job := srv.apiJobCache.tier.GetIfPresent(jobID)
		_, dependencies := srv.jobDependencyCache.tier.GetIfPresent(triggerDependenciesKey(jobID))
		srv.projectStates.mu.RLock()
		_, state := srv.projectStates.entries[projectID]
		srv.projectStates.mu.RUnlock()
		assert.True(t, quota, "quota")
		assert.True(t, job, "job")
		assert.True(t, dependencies, "job dependencies")
		assert.True(t, state, "project state")
	})
}

func closedChannel() chan struct{} {
	closed := make(chan struct{})
	close(closed)
	return closed
}
