package rest

import (
	"context"
	"net/http"
	"strings"

	"github.com/redis/go-redis/v9"

	"strait/internal/access"
	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/redisadapter"
)

// A trigger reads what decides it (the permissions of a person, the project's quota, the job's
// dependencies) from the shared cache on every request, so a change made by another server holds
// for the next one. These reads share one pipeline, sent before the request takes a database
// connection. Each cache serves such a read only where it would have served its own, and reads
// again otherwise.

type prefetchContextKey[K comparable, V any] struct{}

// withPrefetch carries a shared-cache read to the handlers of the request.
func withPrefetch[K comparable, V any](ctx context.Context, read *straitcache.Prefetch[K, V]) context.Context {
	if read == nil {
		return ctx
	}
	return context.WithValue(ctx, prefetchContextKey[K, V]{}, read)
}

// prefetched returns the read of the request for a cache with these types, or nil. The cache
// compares its tier and key before it uses it.
func prefetched[K comparable, V any](ctx context.Context) *straitcache.Prefetch[K, V] {
	read, _ := ctx.Value(prefetchContextKey[K, V]{}).(*straitcache.Prefetch[K, V])
	return read
}

type jobDependencyRead = straitcache.Prefetch[jobDepsCacheKey, []domain.JobDependency]

// triggeredJobID returns the id in the path of a request that triggers a job once or in bulk.
func triggeredJobID(r *http.Request) (string, bool) {
	if r.Method != http.MethodPost {
		return "", false
	}
	rest, ok := strings.CutPrefix(strings.TrimSuffix(r.URL.Path, "/"), "/v2/jobs/")
	if !ok {
		return "", false
	}
	jobID, tail, _ := strings.Cut(rest, "/")
	if tail != triggerAction && tail != bulkTriggerAction {
		return "", false
	}
	id, err := uuidOf(domain.IDPrefixJob, jobID)
	return id, err == nil
}

// queueJobDependencies adds the dependencies of the job r triggers to pipe. The job is only the
// one the path names: the read is used after the handler found the job in the caller's project.
func (s *Server) queueJobDependencies(ctx context.Context, pipe redis.Pipeliner, r *http.Request) *jobDependencyRead {
	jobID, ok := triggeredJobID(r)
	if !ok || !s.jobDependencyCache.cacheEnabled() {
		return nil
	}
	return s.jobDependencyCache.tier.QueueGet(ctx, pipe, triggerDependenciesKey(jobID))
}

// prefetchPersonTrigger reads, for a signed-in person who triggers a job or a pipeline, the
// permissions, the quota and the dependencies in one round trip. An API key carries its
// permissions, and its reads travel with its authentication (see prefetchAuth).
func (s *Server) prefetchPersonTrigger(r *http.Request) *http.Request {
	ctx := r.Context()
	if actorTypeFromContext(ctx) != string(access.KindUser) || !s.permCache.cacheEnabled() || !s.permCache.shared() {
		return r
	}
	projectID, userID := projectIDFromContext(ctx), actorFromContext(ctx)
	if _, job := triggeredJobID(r); projectID == "" || (!job && !isPipelineTriggerRequest(r)) {
		return r
	}
	pipe := s.permCache.redis.Pipeline()
	pipeCtx := redisadapter.With(ctx, redisadapter.Cache)
	permissions := s.permCache.inner.QueueGet(pipeCtx, pipe, s.permCache.key(projectID, userID))
	quota := s.quotaCache.QueueGet(pipeCtx, pipe, projectID)
	dependencies := s.queueJobDependencies(pipeCtx, pipe, r)
	// A read that did not reach Redis holds its error, and its cache reads again.
	_, _ = pipe.Exec(pipeCtx)
	ctx = withPrefetch(ctx, permissions)
	ctx = withQuotaPrefetch(ctx, projectID, quota)
	return r.WithContext(withPrefetch(ctx, dependencies))
}
