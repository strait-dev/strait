package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/ratelimit"
	"strait/internal/store"
)

func TestAuditExportRateLimit_BlocksAfterThreshold_REC101(t *testing.T) {
	t.Parallel()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	ms := &APIStoreMock{
		GetRecordHeadFunc: auditTestRecordHead,
		StreamAuditEventsFunc: func(_ context.Context, _ string, _ store.AuditStreamFilter, fn func(*domain.AuditEvent) error) error {
			return fn(&domain.AuditEvent{
				ID:        "ev-1",
				ProjectID: "proj-1",
				Action:    domain.AuditActionJobCreated,
				CreatedAt: time.Now(),
			})
		},
		GetAuditExportRowCapFunc: func(_ context.Context, _ string) (int64, error) {
			return 100, nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error { return nil }),
	}

	srv := newTestServer(t, ms, nil, nil)
	srv.rateLimiter = ratelimit.NewRedisRateLimiter(rdb, true)

	handler := TypedHandler(srv, http.StatusOK, srv.handleExportAuditEvents)

	makeExport := func(projectID string) int {
		now := time.Now().UTC()
		from := now.Add(-time.Hour).Format(time.RFC3339)
		to := now.Format(time.RFC3339)
		url := "/v2/audit-events/export?format=ndjson&from=" + from + "&to=" + to

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
		ctx := context.WithValue(req.Context(), ctxProjectIDKey, projectID)
		ctx = context.WithValue(ctx, ctxActorIDKey, "internal:admin")
		ctx = context.WithValue(ctx, ctxActorTypeKey, "internal")
		req = req.WithContext(ctx)

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w.Code
	}

	// First 10 exports should succeed.
	for range 10 {
		code := makeExport("proj-1")
		require.NotEqual(t, http.
			StatusTooManyRequests,
			code)
	}

	// 11th export should be rate-limited.
	code := makeExport("proj-1")
	assert.Equal(
		t, http.StatusTooManyRequests,
		code,
	)
}

func TestAuditExportRateLimit_DifferentProjectsIndependent(t *testing.T) {
	t.Parallel()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	ms := &APIStoreMock{
		GetRecordHeadFunc: auditTestRecordHead,
		StreamAuditEventsFunc: func(_ context.Context, _ string, _ store.AuditStreamFilter, fn func(*domain.AuditEvent) error) error {
			return fn(&domain.AuditEvent{
				ID:        "ev-1",
				Action:    domain.AuditActionJobCreated,
				CreatedAt: time.Now(),
			})
		},
		GetAuditExportRowCapFunc: func(_ context.Context, _ string) (int64, error) {
			return 100, nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error { return nil }),
	}

	srv := newTestServer(t, ms, nil, nil)
	srv.rateLimiter = ratelimit.NewRedisRateLimiter(rdb, true)

	handler := TypedHandler(srv, http.StatusOK, srv.handleExportAuditEvents)

	makeExport := func(projectID string) int {
		now := time.Now().UTC()
		from := now.Add(-time.Hour).Format(time.RFC3339)
		to := now.Format(time.RFC3339)
		url := "/v2/audit-events/export?format=ndjson&from=" + from + "&to=" + to

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
		ctx := context.WithValue(req.Context(), ctxProjectIDKey, projectID)
		ctx = context.WithValue(ctx, ctxActorIDKey, "internal:admin")
		ctx = context.WithValue(ctx, ctxActorTypeKey, "internal")
		req = req.WithContext(ctx)

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w.Code
	}

	// Exhaust proj-a's quota.
	for range 10 {
		code := makeExport("proj-a")
		require.NotEqual(t, http.
			StatusTooManyRequests,
			code)
	}

	// proj-a is now exhausted.
	code := makeExport("proj-a")
	assert.Equal(
		t, http.StatusTooManyRequests,
		code,
	)

	// proj-b should still be allowed.
	code = makeExport("proj-b")
	assert.NotEqual(t, http.StatusTooManyRequests,

		code)
}
