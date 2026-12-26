package config

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// docOnlyEnvNames are documented in the env table but are not Config fields.
var docOnlyEnvNames = map[string]string{
	"CACHE_STATUS_READMODEL_TTL": "read by nothing since the cache of run states is gone; its row goes with the next change of the page",
}

// exampleOnlyEnvNames are in .env.example for the dashboard and tooling in the
// same repository, not for the Go server.
var exampleOnlyEnvNames = map[string]string{
	"AUTH_DATABASE_URL":          "dashboard",
	"BETTER_AUTH_SECRET":         "dashboard",
	"BETTER_AUTH_URL":            "dashboard",
	"DISABLE_EMAIL_VERIFICATION": "dashboard",
	"GITHUB_CLIENT_ID":           "dashboard",
	"GITHUB_CLIENT_SECRET":       "dashboard",
	"GOOGLE_CLIENT_ID":           "dashboard",
	"GOOGLE_CLIENT_SECRET":       "dashboard",
	"NGROK_AUTHTOKEN":            "local tooling",
	"OAUTH_APPS_ENABLED":         "dashboard",
	"OIDC_PRIVATE_KEY_PEM":       "local OIDC test issuer",
	"SENTRY_AUTH_TOKEN":          "release tooling",
	"SENTRY_ORG":                 "release tooling",
	"SENTRY_PROJECT":             "release tooling",
	"STRAIT_API_URL":             "dashboard",
	"UPSTASH_REDIS_REST_TOKEN":   "dashboard",
	"UPSTASH_REDIS_REST_URL":     "dashboard",
	"VITE_BASE_URL":              "dashboard",
	"VITE_GOOGLE_CLIENT_ID":      "dashboard",
	"VITE_POSTHOG_HOST":          "dashboard",
	"VITE_POSTHOG_KEY":           "dashboard",
	"VITE_SENTRY_DSN":            "dashboard",
	"VITE_SENTRY_ENVIRONMENT":    "dashboard",
}

func TestCFG043EnvDocsListEveryVariable(t *testing.T) {
	t.Parallel()

	repoRoot := filepath.Join("..", "..", "..", "..")
	example, err := os.ReadFile(filepath.Join(repoRoot, ".env.example"))
	require.NoError(t, err)
	docs, err := os.ReadFile(filepath.Join(repoRoot, "apps", "docs", "configuration", "environment-variables.mdx"))
	require.NoError(t, err)

	exampleNames := matchSet(`(?m)^#?\s*([A-Z][A-Z0-9_]+)=`, example)
	docNames := matchSet("(?m)^\\|\\s*`([A-Z][A-Z0-9_]+)`\\s*\\|", docs)

	known := map[string]bool{}
	for _, n := range KnownConfigEnvNames() {
		known[n] = true
	}
	require.Greater(t, len(known), 200)

	for name := range known {
		assert.True(t, exampleNames[name], "%s is a Config variable missing from .env.example", name)
		assert.True(t, docNames[name], "%s is a Config variable missing from the env docs table", name)
	}
	for name := range docNames {
		_, docOnly := docOnlyEnvNames[name]
		assert.True(t, known[name] || docOnly, "%s is in the env docs table but is not a Config variable", name)
	}
	for name := range exampleNames {
		_, exampleOnly := exampleOnlyEnvNames[name]
		assert.True(t, known[name] || removedEnvVarSet()[name] || exampleOnly, "%s is in .env.example but is not a Config variable", name)
	}
}

func matchSet(pattern string, data []byte) map[string]bool {
	out := map[string]bool{}
	for _, m := range regexp.MustCompile(pattern).FindAllSubmatch(data, -1) {
		out[string(m[1])] = true
	}
	return out
}

func removedEnvVarSet() map[string]bool {
	out := map[string]bool{}
	for _, n := range removedEnvVars {
		out[n] = true
	}
	return out
}
