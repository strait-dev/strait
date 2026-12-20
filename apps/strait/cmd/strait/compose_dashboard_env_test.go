package main

import (
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"strait/internal/config"
)

// dashboardAppNames is everything the self-host stack may give the running
// dashboard. A new name is a decision: it must not be a credential of the server
// or of the database.
var dashboardAppNames = []string{
	"AUTH_DATABASE_URL", "BETTER_AUTH_SECRET", "BETTER_AUTH_TELEMETRY",
	"BETTER_AUTH_TRUSTED_ORIGINS", "BETTER_AUTH_URL",
	"GITHUB_CLIENT_ID", "GITHUB_CLIENT_SECRET", "GOOGLE_CLIENT_ID", "GOOGLE_CLIENT_SECRET",
	"INTERNAL_SECRET", "LOCAL_EMAIL_OUTBOX", "LOCAL_EMAIL_OUTBOX_PATH",
	"OAUTH_APPS_ENABLED",
	"OIDC_AUDIENCE", "OIDC_ISSUER", "OIDC_PRIVATE_KEY_PEM", "OIDC_PUBLIC_KEY_PEM", "PORT",
	"RESEND_API_KEY", "RESEND_FROM_EMAIL", "SESSION_AUDIENCE", "SESSION_ISSUER",
	"STRAIT_API_URL", "UPSTASH_REDIS_REST_TOKEN", "UPSTASH_REDIS_REST_URL",
	"VITE_SENTRY_DSN", "VITE_SENTRY_ENVIRONMENT",
}

// dashboardMigrateNames is everything the dashboard's schema step may be given.
var dashboardMigrateNames = []string{
	"AUTH_DATABASE_URL", "BETTER_AUTH_SECRET", "BETTER_AUTH_URL", "OIDC_AUDIENCE", "OIDC_ISSUER",
}

// dashboardOnlySecrets must never reach a server service.
var dashboardOnlySecrets = []string{
	"AUTH_DATABASE_URL", "BETTER_AUTH_SECRET", "GITHUB_CLIENT_SECRET", "GOOGLE_CLIENT_SECRET",
	"OIDC_PRIVATE_KEY_PEM", "STRAIT_DASHBOARD_DB_PASSWORD", "UPSTASH_REDIS_REST_TOKEN",
}

// serverOnlySecrets must never reach a dashboard service, as a name or inside a
// value. Every server setting outside dashboardAppNames is refused too; these
// are named so the list does not depend on config.Config.
var serverOnlySecrets = []string{
	"POSTGRES_PASSWORD", "STRAIT_APP_DB_PASSWORD", "STRAIT_PURGE_DB_PASSWORD",
	"DATABASE_URL", "DATABASE_DIRECT_URL", "DATABASE_PLATFORM_URL", "DATABASE_PURGE_URL",
	"JWT_SIGNING_KEY", "ENCRYPTION_KEY", "ENCRYPTION_KEY_OLD", "SECRET_ENCRYPTION_KEY",
	"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
	"AUDIT_SIEM_AUTH_TOKEN", "STRAIT_PROFILING_SECRET", "PYROSCOPE_AUTH_TOKEN",
	"OPERATOR_ALERT_WEBHOOK_URL", "OTEL_EXPORTER_OTLP_HEADERS", "HTTPS_PROXY",
}

// serverLibraryEnv is read by the server's libraries and the Go runtime rather
// than by config.Config.
var serverLibraryEnv = []string{
	// net/http proxy, used by the trace, log, error, mail, and AWS clients.
	"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
	"SSL_CERT_FILE", "SSL_CERT_DIR",
	// OpenTelemetry exporters and resource.
	"OTEL_EXPORTER_OTLP_HEADERS", "OTEL_EXPORTER_OTLP_TRACES_HEADERS", "OTEL_EXPORTER_OTLP_LOGS_HEADERS",
	"OTEL_EXPORTER_OTLP_TIMEOUT", "OTEL_EXPORTER_OTLP_COMPRESSION", "OTEL_EXPORTER_OTLP_CERTIFICATE",
	"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_KEY",
	"OTEL_RESOURCE_ATTRIBUTES",
	// AWS SDK, for KEY_PROVIDER=aws-kms and BLOB_S3_BUCKET.
	"AWS_REGION", "AWS_DEFAULT_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
	"AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME", "AWS_WEB_IDENTITY_TOKEN_FILE",
	"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_CREDENTIALS_FULL_URI",
	"AWS_CONTAINER_AUTHORIZATION_TOKEN", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
	"AWS_EC2_METADATA_DISABLED", "AWS_CA_BUNDLE", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_KMS",
	"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL_STS",
	// Go runtime.
	"GOMAXPROCS", "GOMEMLIMIT", "GOGC", "GODEBUG", "GOTRACEBACK",
}

type composeEnvService struct {
	EnvFile     yaml.Node          `yaml:"env_file"`
	Environment map[string]*string `yaml:"environment"`
}

func readComposeEnvServices(t *testing.T, path string) map[string]composeEnvService {
	t.Helper()
	var file struct {
		Services map[string]composeEnvService `yaml:"services"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(readRepoFile(t, path)), &file))
	require.NotEmpty(t, file.Services)
	return file.Services
}

// containerEnvironment is what a service of the merged stack is started with when
// .env.selfhost holds env: an env file hands over all of it, then a bare name
// takes the value of env and leaves the variable alone otherwise.
func containerEnvironment(t *testing.T, service string, env map[string]string) map[string]string {
	t.Helper()
	merged := map[string]*string{}
	out := map[string]string{}
	for _, path := range []string{"../../../../docker-compose.base.yml", "../../../../docker-compose.selfhost.yml"} {
		definition := readComposeEnvServices(t, path)[service]
		if !definition.EnvFile.IsZero() {
			maps.Copy(out, env)
		}
		maps.Copy(merged, definition.Environment)
	}
	require.NotEmpty(t, merged, service)
	for name, value := range merged {
		if value == nil {
			if got, ok := env[name]; ok {
				out[name] = got
			}
			continue
		}
		out[name] = resolveCompose(t, requiredAsDefault(*value), env)
	}
	return out
}

// everySettingSet is an .env.selfhost that sets every name the stack knows, each
// to a value that says which name it came from.
func everySettingSet(t *testing.T) map[string]string {
	t.Helper()
	env := map[string]string{}
	for _, names := range [][]string{
		serverSettings(t, reflect.TypeFor[config.Config]()),
		serverLibraryEnv, serverOnlySecrets, dashboardOnlySecrets, dashboardAppNames,
	} {
		for _, name := range names {
			env[name] = "<from " + name + ">"
		}
	}
	return env
}

// .env.selfhost holds every credential of the installation, so no service loads
// it whole: each one names what it is given.
func TestSelfhostComposeSecretsStayOnTheirSide(t *testing.T) {
	t.Parallel()
	env := everySettingSet(t)

	t.Run("SEC-093 no service loads an env file", func(t *testing.T) {
		t.Parallel()
		for _, path := range []string{"../../../../docker-compose.base.yml", "../../../../docker-compose.selfhost.yml"} {
			for name, service := range readComposeEnvServices(t, path) {
				assert.True(t, service.EnvFile.IsZero(), "%s in %s loads an env file", name, path)
			}
		}
	})

	t.Run("SEC-094 no server secret reaches a dashboard service", func(t *testing.T) {
		t.Parallel()
		for service, allowed := range map[string][]string{
			"strait-app": dashboardAppNames, "strait-app-migrate": dashboardMigrateNames,
		} {
			got := containerEnvironment(t, service, env)
			for name, value := range got {
				assert.Contains(t, allowed, name, "%s is given %s", service, name)
				for _, secret := range serverOnlySecrets {
					assert.NotContains(t, value, "<from "+secret+">", "%s: %s carries %s", service, name, secret)
				}
			}
			for _, secret := range serverOnlySecrets {
				assert.NotContains(t, got, secret, service)
			}
		}
		assert.NotContains(t, containerEnvironment(t, "strait-app-migrate", env), "INTERNAL_SECRET")
	})

	t.Run("SEC-095 no dashboard secret reaches a server service", func(t *testing.T) {
		t.Parallel()
		for _, service := range []string{"strait", "strait-migrate"} {
			for name, value := range containerEnvironment(t, service, env) {
				assert.NotContains(t, dashboardOnlySecrets, name, service)
				for _, secret := range dashboardOnlySecrets {
					assert.NotContains(t, value, "<from "+secret+">", "%s: %s carries %s", service, name, secret)
				}
			}
		}
	})

	t.Run("CFG-058 every dashboard setting an operator writes reaches the dashboard", func(t *testing.T) {
		t.Parallel()
		// The stack decides these: they name its own services.
		decided := []string{"AUTH_DATABASE_URL", "BETTER_AUTH_URL", "PORT", "STRAIT_API_URL"}
		for service, allowed := range map[string][]string{
			"strait-app": dashboardAppNames, "strait-app-migrate": dashboardMigrateNames,
		} {
			got := containerEnvironment(t, service, env)
			for _, name := range allowed {
				if slices.Contains(decided, name) {
					assert.NotEmpty(t, got[name], "%s: %s", service, name)
					continue
				}
				assert.Contains(t, got[name], "<from "+name+">", "%s ignores %s of .env.selfhost", service, name)
			}
		}
	})

	t.Run("CFG-059 every variable the dashboard server reads is named by the stack", func(t *testing.T) {
		t.Parallel()
		// Set by the image, or read only while the image is built.
		notFromTheStack := []string{"NODE_ENV"}
		for _, name := range dashboardReads(t) {
			if slices.Contains(notFromTheStack, name) {
				continue
			}
			assert.Contains(t, dashboardAppNames, name, "the dashboard reads %s but the stack never gives it", name)
		}
	})

	t.Run("CFG-060 the variables the server's libraries read reach the API, unset by default", func(t *testing.T) {
		t.Parallel()
		set := containerEnvironment(t, "strait", env)
		unset := containerEnvironment(t, "strait", map[string]string{
			"INTERNAL_SECRET": "i", "JWT_SIGNING_KEY": "j", "ENCRYPTION_KEY": "e",
			"STRAIT_APP_DB_PASSWORD": "a", "STRAIT_PURGE_DB_PASSWORD": "p",
		})
		for _, name := range serverLibraryEnv {
			assert.Equal(t, "<from "+name+">", set[name], "%s of .env.selfhost does not reach the API", name)
			assert.NotContains(t, unset, name, "%s must stay unset unless the operator sets it", name)
		}
	})
}

var processEnvRead = regexp.MustCompile(`process\.env(?:\.|\[["'])([A-Z][A-Z0-9_]*)`)

// dashboardReads is every variable the dashboard's server code reads at run time.
func dashboardReads(t *testing.T) []string {
	t.Helper()
	const app = "../../../app"
	files := []string{filepath.Join(app, "instrument.server.ts"), filepath.Join(app, "scripts", "migrate-image.ts")}
	require.NoError(t, filepath.WalkDir(filepath.Join(app, "src"), func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if entry.Name() == "__tests__" {
				return filepath.SkipDir
			}
			return nil
		}
		if (strings.HasSuffix(path, ".ts") || strings.HasSuffix(path, ".tsx")) && !strings.Contains(path, ".test.") {
			files = append(files, path)
		}
		return nil
	}))

	var names []string
	for _, path := range files {
		source, err := os.ReadFile(path)
		require.NoError(t, err)
		for _, match := range processEnvRead.FindAllStringSubmatch(string(source), -1) {
			names = append(names, match[1])
		}
	}
	slices.Sort(names)
	names = slices.Compact(names)
	require.Contains(t, names, "AUTH_DATABASE_URL", "the scan must find the dashboard's reads")
	return names
}
