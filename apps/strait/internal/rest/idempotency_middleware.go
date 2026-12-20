package rest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"strait/internal/crashpoint"
	"strait/internal/store"
)

// idempotencyKeyTTL is the default time-to-live for idempotency keys.
const idempotencyKeyTTL = 24 * time.Hour

// maxIdempotencyResponseBytes caps the in-memory body buffer the
// middleware retains for replay. Mirrors maxRLSBufferedResponseBytes.
// Responses that exceed the cap are streamed to the client in full but
// are never memoized: the pending row is deleted instead so retries
// proceed without seeing a truncated cached body.
const maxIdempotencyResponseBytes = 16 << 20

// defaultIdempotencyCleanupTimeout is the fallback when
// config.IdempotencyCleanupTimeout is unset (test servers, missing
// env). It caps how long the middleware will block waiting for
// DeleteIdempotencyKey when releasing a pending row after a panic, a
// non-2xx response, or an overflowed body. The cleanup runs against a
// context that outlives the request (context.WithoutCancel) so the
// request handler canceling its own ctx does not strand the pending
// row for the full TTL.
const defaultIdempotencyCleanupTimeout = 5 * time.Second

// canonicalizeIdempotencyPath collapses cosmetic path differences so
// callers that hit the same logical resource hash to the same composite
// key. Without this, a client retrying with "/v2/jobs/" or "/v2//jobs"
// would compute a different key than the original "/v2/jobs" call and
// re-execute the operation. path.Clean handles "..", "//", and trailing
// slashes. It intentionally preserves case because chi routes are
// case-sensitive and distinct routes must not share an idempotency cache key.
func canonicalizeIdempotencyPath(p string) string {
	if p == "" {
		return "/"
	}
	cleaned := path.Clean(p)
	// path.Clean on "/foo/" yields "/foo", on "/" yields "/", on "" yields ".".
	if cleaned == "." {
		return "/"
	}
	return cleaned
}

// idempotencyPath is the path a key is scoped by: cleaned, with every uuid
// parameter of the route in canonical form, so that one resource has one path
// however its id was written. A text parameter keeps its spelling, which is
// part of what it names.
func idempotencyPath(r *http.Request) string {
	cleaned := canonicalizeIdempotencyPath(r.URL.Path)
	rctx := chi.RouteContext(r.Context())
	if rctx == nil {
		return cleaned
	}
	segments := strings.Split(cleaned, "/")
	parts := strings.Split(canonicalizeIdempotencyPath(rctx.RoutePattern()), "/")
	if len(parts) != len(segments) {
		return cleaned
	}
	for i, part := range parts {
		name, isParam := strings.CutPrefix(part, "{")
		if !isParam {
			continue
		}
		name = strings.TrimSuffix(name, "}")
		if isTextPathParam(name) {
			continue
		}
		if id, ok := canonicalUUID(rctx.URLParam(name)); ok {
			segments[i] = id
		}
	}
	return strings.Join(segments, "/")
}

// idempotencyCompositeKey returns a length-prefixed SHA-256 of the
// scoping components. Length prefixes make the encoding injective so
// two distinct (actor, path, env, key) tuples can never collide via
// separator confusion (e.g. a path containing ":env:"). The hex digest
// is also bounded to a known column-friendly length regardless of the
// input sizes.
func idempotencyCompositeKey(actorID, route, envID, key string) string {
	return idempotencyDigest(actorID, route, envID, key)
}

// idempotencyRequestHash is what a key is compared by: the query parameters in
// any order and the body. A JSON body is compared by its value, so another key
// order or spacing is the same request.
func idempotencyRequestHash(query url.Values, body []byte) string {
	if canonical, _, err := canonicalizePayload(body); err == nil {
		body = canonical
	}
	return idempotencyDigest(query.Encode(), string(body))
}

func idempotencyDigest(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		// Every input is HTTP-bounded: keys ≤ maxIdempotencyKeyLength,
		// paths capped by chi's request line limit, actor/env ids fit in a
		// CHAR(36)-style column, bodies by the request size limit. Clamping
		// to math.MaxUint32 is therefore a noop in practice, but the explicit
		// guard makes the int→uint32
		// conversion provably safe and silences gosec G115.
		n := min(len(part), math.MaxUint32)
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(n)) // #nosec G115 -- clamped above to math.MaxUint32
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// idempotencyCleanupTimeout returns the configured cleanup deadline,
// falling back to defaultIdempotencyCleanupTimeout when config is nil
// or unset. Centralizing the lookup avoids nil-deref in tests that
// build a Server without a fully-populated config.
func (s *Server) idempotencyCleanupTimeout() time.Duration {
	if s.config != nil && s.config.IdempotencyCleanupTimeout > 0 {
		return s.config.IdempotencyCleanupTimeout
	}
	return defaultIdempotencyCleanupTimeout
}

// idempotencyFailOpen reports whether the middleware should fall
// through to the handler (no dedupe) when the idempotency store is
// unreachable. Default is false: fail closed with 503 so non-idempotent
// operations are never executed twice during a store outage.
func (s *Server) idempotencyFailOpen() bool {
	return s.config != nil && s.config.IdempotencyFailOpen
}

// runIdempotencyCleanup executes DeleteIdempotencyKey against a
// detached, time-bounded context and surfaces failures via slog so an
// operator can alert on stuck pending rows. The detached context
// (context.WithoutCancel) means cleanup outlives a canceled request
// (timeout middleware, client disconnect). defer cancel() guarantees
// timer release even if DeleteIdempotencyKey panics.
func (s *Server) runIdempotencyCleanup(parentCtx context.Context, scope store.ProjectScope, compositeKey, keyHash string) {
	cleanupCtx, cancel := context.WithTimeout(store.ContextWithoutTx(context.WithoutCancel(parentCtx)), s.idempotencyCleanupTimeout())
	defer cancel()
	if _, err := s.idempotencyStore().DeleteIdempotencyKey(cleanupCtx, scope, compositeKey); err != nil {
		slog.Warn("idempotency cleanup failed; pending row may block retries until TTL",
			"idempotency_key_hash", keyHash,
			fieldProjectID, scope.ProjectID(),
			"ttl", idempotencyKeyTTL,
			fieldError, err)
	}
}

// runIdempotencyCleanupInRequestTx deletes the pending row on the request's own
// transaction. When the request holds a transaction, the pending row was
// inserted on it and stays invisible to every other connection until it
// commits, so a delete on a detached connection removes nothing and the
// transaction then commits the pending row. Running the delete on the same
// transaction makes the release and the commit one atomic step.
func (s *Server) runIdempotencyCleanupInRequestTx(parentCtx context.Context, scope store.ProjectScope, compositeKey, keyHash string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parentCtx), s.idempotencyCleanupTimeout())
	defer cancel()
	if _, err := s.idempotencyStore().DeleteIdempotencyKey(ctx, scope, compositeKey); err != nil {
		slog.Warn("idempotency release failed inside the request transaction",
			"idempotency_key_hash", keyHash,
			fieldProjectID, scope.ProjectID(),
			fieldError, err)
	}
}

type idempotencyForgetKey struct{}

// forgetIdempotentResult keeps the response of this request out of the
// idempotency cache, so a retry with the same key runs it again. A handler that
// answers 2xx although the server failed part of the work calls it.
func forgetIdempotentResult(ctx context.Context) {
	if forget, ok := ctx.Value(idempotencyForgetKey{}).(*bool); ok {
		*forget = true
	}
}

// idempotencyMiddleware intercepts POST requests that carry an Idempotency-Key
// (or X-Idempotency-Key) header. It implements the insert-pending-first pattern:
//
//  1. Try to INSERT a pending row for the (project_id, compositeKey) pair.
//  2. If acquired, execute the handler, capture the response, and UPDATE the row.
//  3. If completed, replay the cached response with an Idempotency-Replayed header.
//  4. If pending (another request is processing), return 409 Conflict.
//  5. If the key belongs to a request with another body or query, return 422.
//
// The composite key is a hash of (actor, path, env, key) so two callers in
// the same project who pick the same Idempotency-Key string never share a
// cache entry. Only 2xx responses are cached; error responses, and a response
// its handler marked with forgetIdempotentResult, delete the pending row so the
// key can be retried.
//
// When the request runs inside the per-request transaction (rlsTxMiddleware),
// the pending row, the key result, and a release of the key are all written
// on that transaction. The key result then commits with the work it
// describes, so a process killed right after the commit leaves a completed
// key that replays the response, and a rejected request (4xx) leaves no
// pending row behind. Without a request transaction the pending row is
// committed on its own and the result is saved after the handler returns.
func (s *Server) idempotencyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := idempotencyKeyFrom(r)
		if key == "" {
			next.ServeHTTP(w, r)
			return
		}

		if len(key) > maxIdempotencyKeyLength {
			respondError(w, r, http.StatusBadRequest,
				fmt.Sprintf("idempotency key must be %d characters or fewer", maxIdempotencyKeyLength))
			return
		}

		// A request with no project has nowhere to keep a key.
		projectID := projectIDFromContext(r.Context())
		scope, scopeErr := store.NewProjectScope(projectID)
		if scopeErr != nil {
			next.ServeHTTP(w, r)
			return
		}

		// Without an actor, two callers in the same project who pick
		// the same Idempotency-Key would collapse into one cache entry
		// and one of them would silently replay the other's response.
		// Internal-secret-authenticated requests (scheduler, orchestrator,
		// app→API hops) are trusted and need legitimate dedupe across
		// retries, so scope them under a constant "internal" actor; that
		// preserves dedupe within the trust boundary while keeping
		// genuinely anonymous callers off the cache entirely.
		actorID, ok := idempotencyActor(r.Context())
		if !ok {
			next.ServeHTTP(w, r)
			return
		}

		compositeKey := idempotencyCompositeKey(
			actorID,
			idempotencyPath(r),
			environmentIDFromContext(r.Context()),
			key,
		)
		keyHash := hashIdempotencyKey(key)

		body, err := s.bufferRequestBody(w, r)
		if err != nil {
			respondUnreadBody(w, r, err)
			return
		}
		requestHash := idempotencyRequestHash(r.URL.Query(), body)

		s.serveUnderKey(w, r, next, acquiredKey{scope: scope, compositeKey: compositeKey, keyHash: keyHash, projectID: projectID}, requestHash)
	})
}

// serveUnderKey answers from the cache entry, or runs the request when it takes
// the key.
func (s *Server) serveUnderKey(w http.ResponseWriter, r *http.Request, next http.Handler, key acquiredKey, requestHash string) {
	status, respStatus, respHeaders, respBody, err := s.idempotencyStore().TryAcquireIdempotencyKey(r.Context(), key.scope, key.compositeKey, requestHash, idempotencyKeyTTL)
	if err != nil {
		slog.Error("idempotency key acquire failed",
			"idempotency_key_hash", key.keyHash,
			fieldProjectID, key.projectID,
			fieldError, err)
		if !s.idempotencyFailOpen() {
			respondError(w, r, http.StatusServiceUnavailable,
				"idempotency store unavailable; retry later")
			return
		}
		next.ServeHTTP(w, r)
		return
	}

	switch status {
	case store.IdempotencyComplete:
		replayIdempotentResponse(w, respStatus, respHeaders, respBody)

	case store.IdempotencyMismatch:
		slog.Warn("idempotency key reused with a different request",
			"idempotency_key_hash", key.keyHash,
			fieldProjectID, key.projectID)
		respondError(w, r, http.StatusUnprocessableEntity,
			"idempotency key reused with a different request")

	case store.IdempotencyPending:
		respondError(w, r, http.StatusConflict,
			"a request with this idempotency key is currently being processed")

	case store.IdempotencyAcquired:
		s.serveAcquiredKey(w, r, next, key)

	default:
		slog.Error("idempotency store returned unrecognized status; falling through",
			"idempotency_key_hash", key.keyHash,
			fieldProjectID, key.projectID,
			fieldStatus, status)
		next.ServeHTTP(w, r)
	}
}

func idempotencyKeyFrom(r *http.Request) string {
	if key := r.Header.Get("Idempotency-Key"); key != "" {
		return key
	}
	return r.Header.Get("X-Idempotency-Key")
}

// idempotencyActor is who a key belongs to; false keeps the request off the
// cache.
func idempotencyActor(ctx context.Context) (string, bool) {
	if actorID := actorFromContext(ctx); actorID != "" {
		return actorID, true
	}
	if !isInternalCaller(ctx) {
		return "", false
	}
	return wordInternal, true
}

func respondUnreadBody(w http.ResponseWriter, r *http.Request, err error) {
	if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
		respondError(w, r, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body exceeds %d bytes", tooLarge.Limit))
		return
	}
	respondError(w, r, http.StatusBadRequest, "failed to read request body")
}

func replayIdempotentResponse(w http.ResponseWriter, respStatus int, respHeaders http.Header, respBody []byte) {
	// Replay the captured headers verbatim so retries observe the
	// same Content-Type, Location, ETag, Set-Cookie, etc. as the
	// original response. Rows written before the header-snapshot
	// migration store nil headers; fall back to JSON for those.
	dst := w.Header()
	if len(respHeaders) > 0 {
		for k, vals := range respHeaders {
			dst[k] = append([]string(nil), vals...)
		}
	} else {
		dst.Set("Content-Type", mediaTypeJSON)
	}
	dst.Set("Idempotency-Replayed", "true")
	w.WriteHeader(respStatus)
	_, _ = w.Write(respBody) // #nosec G705 -- respBody is our own cached response, not user-controlled
}

// acquiredKey is the pending cache entry a request holds.
type acquiredKey struct {
	scope        store.ProjectScope
	compositeKey string
	keyHash      string
	projectID    string
}

// serveAcquiredKey runs the handler under a pending key, then saves its
// response or drops the key.
func (s *Server) serveAcquiredKey(w http.ResponseWriter, r *http.Request, next http.Handler, key acquiredKey) {
	cw := &captureWriter{ResponseWriter: w, headers: http.Header{}}
	_, inRequestTx := store.TxFromContext(r.Context())

	cleanup, release := s.keyReleasers(r, key, inRequestTx)
	// Use recover() to clean up unconditionally on panic, no
	// matter where in the post-acquire flow the panic happens
	// (handler, CompleteIdempotencyKey, or the cleanup paths
	// themselves). The original panic is re-raised so chi's
	// recoverer still produces a 500 for the client.
	defer func() {
		if rec := recover(); rec != nil {
			cleanup()
			panic(rec)
		}
	}()

	forget := new(bool)
	next.ServeHTTP(cw, r.WithContext(context.WithValue(r.Context(), idempotencyForgetKey{}, forget)))

	// If the captured body overflowed the cap, the caller still
	// got the full response but we cannot memoize a truncated
	// body for replay. Drop the pending row so retries proceed.
	if cw.overflow {
		slog.Warn("idempotency response exceeds cap; dropping cache entry",
			"idempotency_key_hash", key.keyHash,
			fieldProjectID, key.projectID,
			"cap_bytes", maxIdempotencyResponseBytes)
		release()
		return
	}

	// Only cache 2xx responses. Error responses delete the pending
	// row so the client can retry with the same key.
	if cw.statusCode < 200 || cw.statusCode >= 300 || *forget {
		release()
		return
	}

	if inRequestTx {
		s.completeKeyInRequestTx(r, key, cw, release)
		return
	}
	s.completeKeyDetached(r, key, cw, cleanup)
}

// keyReleasers are the two ways to drop a pending key, of which one runs once.
// cleanup uses a detached connection. release drops the row on the connection
// that owns it: the request transaction when there is one.
//
//nolint:contextcheck,nolintlint // the pending key is dropped even when the client has gone
func (s *Server) keyReleasers(r *http.Request, key acquiredKey, inRequestTx bool) (cleanup, release func()) {
	// sync.Once rather than a plain bool: the cleanup closure is reachable
	// from the panic-recovery defer, the overflow branch, and the tx
	// rollback hook. A plain bool would be a TOCTOU hazard if any of those
	// ever ran concurrently.
	var cleanupOnce sync.Once
	cleanup = func() {
		cleanupOnce.Do(func() {
			s.runIdempotencyCleanup(r.Context(), key.scope, key.compositeKey, key.keyHash)
		})
	}
	release = func() {
		if !inRequestTx {
			cleanup()
			return
		}
		cleanupOnce.Do(func() {
			s.runIdempotencyCleanupInRequestTx(r.Context(), key.scope, key.compositeKey, key.keyHash)
		})
	}
	return cleanup, release
}

// completeKeyInRequestTx saves the response so it commits with the work it
// describes.
func (s *Server) completeKeyInRequestTx(r *http.Request, key acquiredKey, cw *captureWriter, release func()) {
	// Save the result on the request transaction so it commits with
	// the work it describes. The crash point sits after the commit,
	// where a kill used to leave a pending key behind a committed run.
	if completeErr := s.idempotencyStore().CompleteIdempotencyKey(
		context.WithoutCancel(r.Context()), key.scope, key.compositeKey, cw.statusCode, cw.headers, cw.body.Bytes(),
	); completeErr != nil {
		slog.Error("idempotency key complete failed",
			"idempotency_key_hash", key.keyHash,
			fieldProjectID, key.projectID,
			fieldError, completeErr)
		release()
		return
	}
	registerTxCompletionHooks(r.Context(), func(context.Context) {
		crashpoint.Hit(crashpoint.APIAfterIdempotencyCommit)
	}, nil)
}

// completeKeyDetached saves the response of a request that held no
// transaction.
//
//nolint:contextcheck,nolintlint // the response is saved even when the client has gone
func (s *Server) completeKeyDetached(r *http.Request, key acquiredKey, cw *captureWriter, cleanup func()) {
	crashpoint.Hit(crashpoint.APIBeforeIdempotencyComplete)
	// Detach from r.Context() because chi's timeout middleware
	// and client disconnects cancel it the moment the handler
	// returns; a canceled context here would race the cache
	// write and force the next retry to re-execute the
	// already-successful operation.
	completeCtx, completeCancel := context.WithTimeout(
		store.ContextWithoutTx(context.WithoutCancel(r.Context())),
		s.idempotencyCleanupTimeout(),
	)
	defer completeCancel()
	if completeErr := s.idempotencyStore().CompleteIdempotencyKey(completeCtx, key.scope, key.compositeKey, cw.statusCode, cw.headers, cw.body.Bytes()); completeErr != nil {
		slog.Error("idempotency key complete failed",
			"idempotency_key_hash", key.keyHash,
			fieldProjectID, key.projectID,
			fieldError, completeErr)
		// Drop the pending row so retries are not blocked by
		// 409 until TTL expires; replay cache is sacrificed.
		cleanup()
	}
}

// replaysAnswers is idempotencyMiddleware for every request but those whose handler keeps the key itself.
func (s *Server) replaysAnswers(keepsOwnKey func(body []byte) bool) func(http.Handler) http.Handler {
	if keepsOwnKey == nil {
		return s.idempotencyMiddleware
	}
	return func(next http.Handler) http.Handler {
		replayed := s.idempotencyMiddleware(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := s.bufferRequestBody(w, r)
			switch {
			case err != nil:
				respondUnreadBody(w, r, err)
			case keepsOwnKey(body):
				next.ServeHTTP(w, r)
			default:
				replayed.ServeHTTP(w, r)
			}
		})
	}
}

// bufferRequestBody reads the body within the request size limit and puts it
// back for the handler.
func (s *Server) bufferRequestBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxRequestBodySize))
	if err != nil {
		return nil, fmt.Errorf("read request body: %w", err)
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return body, nil
}

// captureWriter wraps http.ResponseWriter to capture the response
// status, headers, and body for replay. Body capture is bounded by
// maxIdempotencyResponseBytes: once exceeded, overflow is set, the
// buffer stops growing, and the caller still receives the full bytes
// via the underlying writer. Headers are snapshotted at WriteHeader
// time so replays reproduce the original Content-Type, Location, ETag,
// Set-Cookie, etc.
type captureWriter struct {
	http.ResponseWriter

	statusCode  int
	headers     http.Header
	body        bytes.Buffer
	wroteHeader bool
	overflow    bool
}

func (cw *captureWriter) WriteHeader(code int) {
	if !cw.wroteHeader {
		cw.statusCode = code
		// Snapshot the handler's headers at the moment of commit. We
		// .Clone() because the underlying writer is allowed to mutate
		// the map after WriteHeader returns (e.g. trailers, internal
		// hop-by-hop adjustments) and we do not want the cache write
		// to race with that.
		cw.headers = cw.ResponseWriter.Header().Clone()
		cw.wroteHeader = true
		cw.ResponseWriter.WriteHeader(code)
	}
}

func (cw *captureWriter) Write(b []byte) (int, error) {
	if !cw.wroteHeader {
		cw.WriteHeader(http.StatusOK)
	}
	if !cw.overflow {
		remaining := maxIdempotencyResponseBytes - cw.body.Len()
		switch {
		case remaining <= 0:
			cw.overflow = true
		case len(b) <= remaining:
			cw.body.Write(b)
		default:
			cw.body.Write(b[:remaining])
			cw.overflow = true
		}
	}
	return cw.ResponseWriter.Write(b)
}

// Flush forwards to the underlying writer when it implements
// http.Flusher. Without this method, handlers that call w.(http.Flusher)
// from under idempotencyMiddleware would fail the type assertion, so any
// future SSE-style endpoint accepting Idempotency-Key would 500. The captured
// body is independent of flushes; bytes already streamed remain in cw.body.
func (cw *captureWriter) Flush() {
	if f, ok := cw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Hijack lets WebSocket and similar long-lived upgrade handlers escape
// the buffered-capture path. Returns http.ErrNotSupported (matching
// Push and stdlib convention) when the underlying writer is not a
// Hijacker so callers using errors.Is can detect the missing capability.
func (cw *captureWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := cw.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, http.ErrNotSupported
}

// Push forwards HTTP/2 server push when supported; otherwise returns
// http.ErrNotSupported so callers fall back to non-push delivery rather
// than misinterpret a silent no-op.
func (cw *captureWriter) Push(target string, opts *http.PushOptions) error {
	if p, ok := cw.ResponseWriter.(http.Pusher); ok {
		return p.Push(target, opts)
	}
	return http.ErrNotSupported
}
