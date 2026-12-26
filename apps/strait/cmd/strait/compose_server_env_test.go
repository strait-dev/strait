package main

import (
	"maps"
	"reflect"
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"strait/internal/config"
)

// selfhostStackSets are the server settings the stack decides, whatever
// .env.selfhost says: they describe the stack's own services, or keep its
// outbound guard closed. An empty value means the setting is never given, so the
// server's production default holds.
var selfhostStackSets = map[string]string{
	"ALLOW_PRIVATE_ENDPOINTS":       "false",
	"DATABASE_ALLOW_INSECURE_LOCAL": "true",
	"DATABASE_URL":                  "postgres://strait_app:app@postgres:5432/strait?sslmode=disable",
	"DATABASE_PURGE_URL":            "postgres://strait_purge:purge@postgres:5432/strait?sslmode=disable",
	"MIGRATION_MODE":                "validate",
	"PORT":                          "8080",
	"REDIS_URL":                     "redis://redis:6379",
	// A development environment relaxes security checks, and the route multiplier
	// is refused outside one.
	"STRAIT_ENV":                  "",
	"ROUTE_RATE_LIMIT_MULTIPLIER": "",
}

// serverSettings is every variable config.Load reads.
func serverSettings(t *testing.T, typ reflect.Type) []string {
	t.Helper()
	var names []string
	for field := range typ.Fields() {
		if name := field.Tag.Get("env"); name != "" {
			names = append(names, name)
		}
		if field.Type.Kind() == reflect.Struct {
			names = append(names, serverSettings(t, field.Type)...)
		}
	}
	return names
}

// selfhostServerEnvironment is the environment of the strait service of the
// merged stack. A nil value passes the variable of .env.selfhost through and
// leaves it unset otherwise.
func selfhostServerEnvironment(t *testing.T) map[string]*string {
	t.Helper()
	merged := map[string]*string{}
	for _, path := range []string{"../../../../docker-compose.base.yml", "../../../../docker-compose.selfhost.yml"} {
		var file struct {
			Services map[string]struct {
				Environment map[string]*string `yaml:"environment"`
			} `yaml:"services"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(readRepoFile(t, path)), &file))
		require.NotEmpty(t, file.Services["strait"].Environment, path)
		maps.Copy(merged, file.Services["strait"].Environment)
	}
	return merged
}

// An operator writes server settings into .env.selfhost, which compose reads for
// interpolation only: a setting the service does not name never reaches it.
func TestSelfhostComposeServerSettings(t *testing.T) {
	t.Parallel()
	api := selfhostServerEnvironment(t)
	settings := serverSettings(t, reflect.TypeFor[config.Config]())
	require.Greater(t, len(settings), 200, "the walk must find the settings of config.Config")

	passwords := map[string]string{"STRAIT_APP_DB_PASSWORD": "app", "STRAIT_PURGE_DB_PASSWORD": "purge"}
	reaches := func(t *testing.T, name string) {
		t.Helper()
		value, given := api[name]
		if !assert.True(t, given, "the strait service does not name %s", name) || value == nil {
			return
		}
		env := map[string]string{name: "operator-value"}
		assert.Equal(t, "operator-value", resolveCompose(t, requiredAsDefault(*value), env), "%s ignores .env.selfhost", name)
	}

	t.Run("CFG-054 every server setting reaches the API unless the stack decides it", func(t *testing.T) {
		t.Parallel()
		for _, name := range settings {
			want, decided := selfhostStackSets[name]
			if !decided {
				reaches(t, name)
				continue
			}
			value, given := api[name]
			if want == "" {
				assert.False(t, given, "%s must never be given to the server", name)
				continue
			}
			if assert.True(t, given && value != nil, "the stack must set %s", name) {
				env := maps.Clone(passwords)
				env[name] = "operator-value"
				resolved := resolveCompose(t, requiredAsDefault(*value), env)
				assert.Equal(t, want, resolved, name)
			}
		}
		for name := range selfhostStackSets {
			assert.True(t, slices.Contains(settings, name), "%s is not a server setting", name)
		}
	})

	t.Run("CFG-055 sign in and cloud credential settings reach the API, unset by default", func(t *testing.T) {
		t.Parallel()
		for _, name := range []string{
			"OIDC_ENABLED", "OIDC_ISSUER", "OIDC_AUDIENCE", "OIDC_JWKS_URL", "OIDC_PUBLIC_KEY_PEM",
			// The stack sets the other session settings, so that people can sign in to its dashboard. It gives the
			// public key itself, and the server takes either that or a key set.
			"SESSION_JWKS_URL",
			// Read by the AWS SDK for KEY_PROVIDER=aws-kms and BLOB_S3_BUCKET.
			"AWS_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
		} {
			value, given := api[name]
			if assert.True(t, given, name) {
				assert.Nil(t, value, "%s must stay unset unless the operator sets it", name)
			}
		}
	})

	t.Run("CFG-056 the API is given no secret of the dashboard or the database owner", func(t *testing.T) {
		t.Parallel()
		for _, name := range []string{
			"POSTGRES_PASSWORD", "STRAIT_DASHBOARD_DB_PASSWORD", "AUTH_DATABASE_URL", "BETTER_AUTH_SECRET",
			"OIDC_PRIVATE_KEY_PEM", "GOOGLE_CLIENT_SECRET", "GITHUB_CLIENT_SECRET",
		} {
			assert.NotContains(t, api, name)
		}
	})
}

var requiredReference = regexp.MustCompile(`\$\{([A-Z0-9_]+):\?[^}]*\}`)

// requiredAsDefault drops the "?message" of required references, which
// resolveCompose does not expand, so ${NAME:?why} reads as ${NAME}.
func requiredAsDefault(value string) string {
	return requiredReference.ReplaceAllString(value, "${$1}")
}
