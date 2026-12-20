package rest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/usage"
)

// A browser reads only the headers CORS exposes, so every usage header the API
// sends must be named there, under the same name.
func TestUsageHeadersAreExposedToBrowsers_REST370(t *testing.T) {
	t.Parallel()

	parsed, err := usage.ParseLimits(`{"projects":{"p1":{"runs_per_day":10}}}`)
	require.NoError(t, err)
	reader, err := usage.New(usage.Options{Store: usage.NewMemoryStore(), Limits: parsed})
	require.NoError(t, err)
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:     "test-secret-value",
			JWTSigningKey:      testJWTSigningKey,
			CORSAllowedOrigins: []string{"https://app.example.com"},
		},
		Store:       &APIStoreMock{},
		Queue:       &mockQueue{},
		UsageReader: reader,
	})
	closeOnCleanup(t, srv)

	req := authedProjectRequest(http.MethodGet, "/v2/jobs", "", "p1")
	req.Header.Set("Origin", "https://app.example.com")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	exposed := map[string]bool{}
	for name := range strings.SplitSeq(w.Header().Get("Access-Control-Expose-Headers"), ",") {
		exposed[http.CanonicalHeaderKey(strings.TrimSpace(name))] = true
	}
	var sent []string
	for name := range w.Header() {
		assert.False(t, strings.HasPrefix(name, "X-Usage-"), "%s is not namespaced", name)
		if strings.HasPrefix(name, "X-Strait-Usage-") {
			sent = append(sent, name)
			assert.True(t, exposed[name], "%s is sent but not exposed", name)
		}
	}
	assert.ElementsMatch(t, []string{
		"X-Strait-Usage-Meter", "X-Strait-Usage-Limit", "X-Strait-Usage-Remaining", "X-Strait-Usage-Reset",
	}, sent)
}
