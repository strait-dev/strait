package rest

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"

	"strait/internal/access"
	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/ratelimit"
	"strait/internal/store"
)

// authPrefetch is what the first round trip of an API key request found: the
// lockout of the client address, the shared-cache entry of the key, for a trigger
// the dependencies of the job its path names and, when the process has seen the
// key before, the quota of the project it expects the key to belong to. The reads
// share one pipeline.
//
// The quota is a guess, and it is used only when the key row names the project
// that was guessed (see settle); every other outcome drops it and the quota is
// read when the rate limit needs it.
type authPrefetch struct {
	server   *Server
	lookupFn access.KeyLookup
	loader   func(context.Context, string) (*domain.APIKey, error)

	keyHash string
	check   ratelimit.AuthCheck
	key     *straitcache.Prefetch[string, *domain.APIKey]
	// guess is the project the hint named, empty when it named none.
	guess string
	quota *straitcache.Prefetch[string, *store.ProjectQuota]
	// dependencies is nil unless the request triggers a job.
	dependencies *jobDependencyRead
}

// authPrefetchPool reuses the prefetch carrier, its lookup closure and its
// cache loader across requests. A pooled value keeps only the server it is
// currently serving: releaseAuthPrefetch clears the server and every read
// before the value returns to the pool, so no request data survives reuse.
var authPrefetchPool = sync.Pool{
	New: func() any { return newAuthPrefetch() },
}

func newAuthPrefetch() *authPrefetch {
	pre := &authPrefetch{}
	pre.lookupFn = pre.lookup
	pre.loader = func(ctx context.Context, hash string) (*domain.APIKey, error) {
		return pre.server.apiKeyStore().GetAPIKeyByHash(store.PlatformContext(ctx, store.PlatformCredential), hash)
	}
	return pre
}

func acquireAuthPrefetch(s *Server) *authPrefetch {
	pre, _ := authPrefetchPool.Get().(*authPrefetch)
	if pre == nil {
		pre = newAuthPrefetch()
	}
	pre.server = s
	return pre
}

func releaseAuthPrefetch(pre *authPrefetch) {
	pre.server = nil
	pre.keyHash = ""
	pre.check = ratelimit.AuthCheck{}
	pre.key = nil
	pre.guess = ""
	pre.quota = nil
	pre.dependencies = nil
	authPrefetchPool.Put(pre)
}

// prefetchAuth sends the lockout, key and guessed quota reads of a request in one
// pipeline. It returns nil when the request does not go through the shared
// lockout and key cache, and the ordinary path answers it.
func (s *Server) prefetchAuth(r *http.Request, clientIP string) *authPrefetch {
	authHeader := r.Header.Get("Authorization")
	if !strings.HasPrefix(authHeader, "Bearer strait_") {
		return nil
	}
	pipe, ctx := s.authLimiter.Pipeline(r.Context())
	if pipe == nil {
		return nil
	}
	keyHash, ok := access.KeyHash(authHeader)
	if !ok {
		return nil
	}
	pre := acquireAuthPrefetch(s)
	pre.keyHash = keyHash
	queued := s.authLimiter.QueueCheck(ctx, pipe, clientIP, ratelimit.AuthScopeAPIKey)
	if s.apiKeyCache.cacheEnabled() {
		pre.key = s.apiKeyCache.QueueGet(ctx, pipe, keyHash)
		if pre.key != nil {
			if guess, known := s.apiKeyCache.keyHints().get(keyHash); known {
				pre.guess = guess
				pre.quota = s.quotaCache.QueueGet(ctx, pipe, guess)
			}
		}
	}
	pre.dependencies = s.queueJobDependencies(ctx, pipe, r)
	// The send's error is read by the checks: a missing counter answers redis.Nil,
	// and a pipeline that did not reach Redis leaves every read unanswered, which
	// they treat as no answer.
	_, err := pipe.Exec(ctx)
	pre.check = queued.Resolve(r.Context(), err)
	return pre
}

// lookup is the key lookup of the request: the shared-cache read made already,
// then the ordinary lookup for what it could not serve.
func (p *authPrefetch) lookup(ctx context.Context, keyHash string) (*domain.APIKey, error) {
	s := p.server
	if s.apiKeyCache == nil || keyHash != p.keyHash {
		return s.lookupAPIKeyForAuth(ctx, keyHash)
	}
	return s.apiKeyCache.GetPrefetched(ctx, keyHash, p.loader, p.key)
}

// settle is called with the key that authenticated. The guessed quota rides on
// the request only when the key belongs to the project that was guessed; the hint
// is learned or corrected from the key row either way.
func (p *authPrefetch) settle(ctx context.Context, s *Server, key *domain.APIKey) context.Context {
	node, onNode := ctx.(*apiKeyActorRequestContext)
	if onNode {
		node.dependencies = p.dependencies
	} else {
		ctx = withPrefetch(ctx, p.dependencies)
	}
	switch p.guess {
	case "":
		recordAuthKeyHint(ctx, authKeyHintMiss)
		s.apiKeyCache.keyHints().set(p.keyHash, key.ProjectID)
	case key.ProjectID:
		recordAuthKeyHint(ctx, authKeyHintHit)
		if onNode {
			if p.quota != nil {
				node.quotaRead = quotaPrefetch{projectID: key.ProjectID, read: p.quota}
			}
			return ctx
		}
		return withQuotaPrefetch(ctx, key.ProjectID, p.quota)
	default:
		recordAuthKeyHint(ctx, authKeyHintMismatch)
		s.apiKeyCache.keyHints().set(p.keyHash, key.ProjectID)
	}
	return ctx
}

// refused is called when the request did not authenticate. The guessed quota is
// dropped with it, and the hint of a key that was refused is dropped too, so the
// next request for it does not read a quota it will not use. A key that could not
// be checked keeps its hint.
func (p *authPrefetch) refused(ctx context.Context, s *Server, err error) {
	if p.guess != "" {
		recordAuthKeyHint(ctx, authKeyHintRefused)
	}
	if errors.Is(err, access.ErrUnauthenticated) {
		s.apiKeyCache.keyHints().forget(p.keyHash)
	}
}
