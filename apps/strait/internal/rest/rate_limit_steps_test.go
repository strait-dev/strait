package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// REST-544: each step of the request rate limit brings its own limit, its own window and its own counter.
func TestREST544_EachRateLimitStepHasItsOwnWindow(t *testing.T) {
	t.Parallel()
	quota := func(q *store.ProjectQuota) *quotaCache {
		return newQuotaCache(time.Minute, func(context.Context, string) (*store.ProjectQuota, error) { return q, nil })
	}
	defaults := &config.Config{
		DefaultAPIKeyRateLimit: 300, DefaultAPIKeyRateWindowSecs: 33, RateLimitRequests: 400, RateLimitWindow: 44 * time.Second,
	}
	limited := &domain.APIKey{ID: "key-1", RateLimitRequests: 100, RateLimitWindowSecs: 11}
	project := &store.ProjectQuota{RateLimitRequests: 200, RateLimitWindowSecs: 22}

	for _, tc := range []struct {
		name      string
		cfg       *config.Config
		key       *domain.APIKey
		quota     *store.ProjectQuota
		projectID string
		want      resolvedRateLimit
	}{
		{"the key's own limit", defaults, limited, project, "proj-1", resolvedRateLimit{limit: 100, windowSecs: 11, key: "rl:apikey:key-1"}},
		{"the project's limit", defaults, &domain.APIKey{ID: "key-1"}, project, "proj-1", resolvedRateLimit{limit: 200, windowSecs: 22, key: "rl:project:proj-1"}},
		{"a key limit with no window is no limit", defaults, &domain.APIKey{ID: "key-1", RateLimitRequests: 100}, project, "proj-1", resolvedRateLimit{limit: 200, windowSecs: 22, key: "rl:project:proj-1"}},
		{"the default by key", defaults, &domain.APIKey{ID: "key-1"}, nil, "proj-1", resolvedRateLimit{limit: 300, windowSecs: 33, key: "rl:apikey:key-1"}},
		{"the default by project", defaults, nil, nil, "proj-1", resolvedRateLimit{limit: 300, windowSecs: 33, key: "rl:project:proj-1"}},
		{"the limit by address", defaults, nil, nil, "", resolvedRateLimit{limit: 400, windowSecs: 44, key: "rl:ip:192.0.2.1"}},
		{"no limit set", &config.Config{}, nil, nil, "proj-1", resolvedRateLimit{}},
	} {
		t.Run("REST-544 "+tc.name, func(t *testing.T) {
			t.Parallel()
			s := &Server{config: tc.cfg, quotaCache: quota(tc.quota)}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
			ctx, keyID := req.Context(), ""
			if tc.key != nil {
				ctx, keyID = context.WithValue(ctx, ctxAuthKeyObjKey, tc.key), tc.key.ID
			}
			assert.Equal(t, tc.want, s.resolveRateLimit(ctx, req, tc.projectID, keyID))
		})
	}
}
