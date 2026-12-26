package main

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"strait/internal/pgtuning"
)

func TestComposeRuntimeContract(t *testing.T) {
	t.Parallel()

	base := readRepoFile(t, "../../../../docker-compose.base.yml")
	for _, want := range []string{
		"REDIS_URL: redis://redis:6379",
		"ENCRYPTION_KEY: ${ENCRYPTION_KEY:-",
		"redis:",
		"image: redis:8.12.2-alpine",
		"test: [\"CMD\", \"redis-cli\", \"ping\"]",
		"condition: service_completed_successfully",
	} {
		requireContains(t, base, want)
	}
	requireServiceDependency(t, base, "strait-migrate:", "redis:", "condition: service_healthy")
	requireServiceDependency(t, base, "strait:", "redis:", "condition: service_healthy")

	// A self-hosted stack must not start on the development secrets the base file
	// defaults to.
	selfhost := readRepoFile(t, "../../../../docker-compose.selfhost.yml")
	for _, name := range []string{
		"INTERNAL_SECRET", "JWT_SIGNING_KEY", "ENCRYPTION_KEY", "SECRET_ENCRYPTION_KEY",
		"POSTGRES_PASSWORD", "BETTER_AUTH_SECRET",
	} {
		requireContains(t, selfhost, name+": ${"+name+":?run ./packages/scripts/selfhost-init.sh}")
	}
	requireContains(t, selfhost, "OPERATOR_ALERT_WEBHOOK_URL: ${OPERATOR_ALERT_WEBHOOK_URL:-}")
	requireSelfhostDatabaseRoles(t, base, selfhost)
	// The stack runs as production on a database with no TLS.
	for _, service := range []string{"  strait-migrate:", "  strait:"} {
		requireContains(t, indentedBlock(selfhost, service, "  "), `DATABASE_ALLOW_INSECURE_LOCAL: "true"`)
	}

	dev := readRepoFile(t, "../../docker-compose.yml")
	for _, want := range []string{
		"redis:",
		"- \"127.0.0.1:16379:6379\"",
		"STRAIT_ENV: development",
	} {
		requireContains(t, dev, want)
	}
}

func TestComposeGRPCDefaultsRefusePublicPlaintext(t *testing.T) {
	t.Parallel()

	base := readComposeServices(t, "../../../../docker-compose.base.yml")
	for _, name := range []string{"strait", "strait-api", "strait-engine", "strait-gateway"} {
		service := base[name]
		assert.Equal(t, "127.0.0.1", resolveCompose(t, service.Environment["GRPC_BIND_ADDR"], nil), name)
		assert.Equal(t, "false", resolveCompose(t, service.Environment["GRPC_ALLOW_PLAINTEXT"], nil), name)
	}
	dev := readComposeServices(t, "../../docker-compose.yml")
	assert.Equal(t, "0.0.0.0", resolveCompose(t, dev["strait"].Environment["GRPC_BIND_ADDR"], nil))
	assert.Equal(t, "true", resolveCompose(t, dev["strait"].Environment["GRPC_ALLOW_PLAINTEXT"], nil))
}

type composeService struct {
	Image      string `yaml:"image"`
	PullPolicy string `yaml:"pull_policy"`
	Build      struct {
		Context    string `yaml:"context"`
		Dockerfile string `yaml:"dockerfile"`
	} `yaml:"build"`
	Ports       []string          `yaml:"ports"`
	Profiles    []string          `yaml:"profiles"`
	Environment map[string]string `yaml:"environment"`
}

func readComposeServices(t *testing.T, path string) map[string]composeService {
	t.Helper()
	var file struct {
		Services map[string]composeService `yaml:"services"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(readRepoFile(t, path)), &file))
	require.NotEmpty(t, file.Services)
	return file.Services
}

// The self-hosted stack runs the server and the dashboard built from this
// checkout, keeps its data stores off the host's network, and gives the
// dashboard the secret the server checks.
func TestSelfhostComposeStack(t *testing.T) {
	t.Parallel()
	base := readComposeServices(t, "../../../../docker-compose.base.yml")
	selfhost := readComposeServices(t, "../../../../docker-compose.selfhost.yml")
	const secret = "${INTERNAL_SECRET:?run ./packages/scripts/selfhost-init.sh}"

	t.Run("the server image is built from this checkout", func(t *testing.T) {
		t.Parallel()
		for _, name := range []string{"strait-migrate", "strait"} {
			service := selfhost[name]
			assert.Equal(t, "./apps/strait", service.Build.Context, name)
			assert.Equal(t, "${STRAIT_IMAGE:-strait-selfhost:local}", service.Image, name)
			assert.Equal(t, "${STRAIT_PULL_POLICY:-build}", service.PullPolicy, name)
			assert.Empty(t, base[name].Image, "%s: no image of an older release behind the build", name)
		}
	})

	t.Run("the dashboard image is built from this checkout", func(t *testing.T) {
		t.Parallel()
		for _, name := range []string{"strait-app-migrate", "strait-app"} {
			service := selfhost[name]
			assert.Equal(t, ".", service.Build.Context, name)
			assert.Equal(t, "apps/app/Dockerfile", service.Build.Dockerfile, name)
			assert.Equal(t, "${STRAIT_APP_IMAGE:-strait-app-selfhost:local}", service.Image, name)
			assert.Equal(t, "${STRAIT_PULL_POLICY:-build}", service.PullPolicy, name)
		}
	})

	t.Run("the database and Redis publish no port on the host", func(t *testing.T) {
		t.Parallel()
		for _, name := range []string{"postgres", "redis"} {
			assert.Empty(t, base[name].Ports, name)
			assert.Empty(t, selfhost[name].Ports, name)
		}
	})

	t.Run("INS-024 ClickHouse is optional, closed to the host, and the server's when it is on", func(t *testing.T) {
		t.Parallel()
		warehouse := selfhost["clickhouse"]
		assert.Equal(t, []string{"analytics"}, warehouse.Profiles, "only its own profile starts it")
		assert.Empty(t, warehouse.Ports)
		assert.NotContains(t, base, "clickhouse")

		api := selfhost["strait"].Environment
		assert.Empty(t, api["CLICKHOUSE_ENABLED"], "off unless .env.selfhost turns it on")
		assert.Empty(t, api["CLICKHOUSE_EXPORT_ENABLED"])
		env := map[string]string{"CLICKHOUSE_PASSWORD": "secret"}
		assert.Equal(t, "clickhouse://strait:secret@clickhouse:9000", resolveCompose(t, api["CLICKHOUSE_URL"], env))
		assert.Equal(t, "strait", warehouse.Environment["CLICKHOUSE_USER"])
		assert.Equal(t, "secret", resolveCompose(t, warehouse.Environment["CLICKHOUSE_PASSWORD"], env))
	})

	t.Run("the dashboard sends the secret the server checks", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, secret, selfhost["strait"].Environment["INTERNAL_SECRET"])
		assert.Equal(t, secret, selfhost["strait-app"].Environment["INTERNAL_SECRET"])
		assert.NotContains(t, selfhost["strait-app-migrate"].Environment, "INTERNAL_SECRET")
	})

	t.Run("a mail key set by the operator reaches the dashboard", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "${RESEND_API_KEY:-re_selfhost_placeholder}", selfhost["strait-app"].Environment["RESEND_API_KEY"])
	})

	// The server refuses to start with a mail key and no from address, so its defaults
	// are empty (the dashboard's placeholder key would make a stack without mail fail)
	// and a value the operator sets in .env.selfhost reaches it.
	t.Run("the mail key and from address reach the server, empty by default", func(t *testing.T) {
		t.Parallel()
		api := selfhost["strait"].Environment
		for _, name := range []string{"RESEND_API_KEY", "RESEND_FROM_EMAIL"} {
			assert.Empty(t, resolveCompose(t, api[name], nil), "%s defaults to empty so a stack without mail starts", name)
			assert.Equal(t, "operator-"+name,
				resolveCompose(t, api[name], map[string]string{name: "operator-" + name}), name)
		}
		assert.NotContains(t, api["RESEND_API_KEY"], "re_selfhost_placeholder")
	})

	// The API validates a drain URL and the worker in the same process dials it, so the
	// list the operator writes has to reach that service. Empty refuses every private drain.
	t.Run("CFG-051 the log drain allowlist reaches the server, empty by default", func(t *testing.T) {
		t.Parallel()
		const name = "LOG_DRAIN_ALLOWED_PRIVATE_HOSTS"
		value, set := selfhost["strait"].Environment[name]
		require.True(t, set, "the server service must be given %s", name)
		assert.Empty(t, resolveCompose(t, value, nil))
		assert.Equal(t, "10.20.0.0/16,loki.internal",
			resolveCompose(t, value, map[string]string{name: "10.20.0.0/16,loki.internal"}))
	})

	t.Run("the API allows the dashboard origin unless CORS_ALLOWED_ORIGINS is set", func(t *testing.T) {
		t.Parallel()
		cors := selfhost["strait"].Environment["CORS_ALLOWED_ORIGINS"]
		assert.Equal(t, "http://localhost:3000", resolveCompose(t, cors, nil))
		assert.Equal(t, "https://dashboard.example.com",
			resolveCompose(t, cors, map[string]string{"DASHBOARD_ORIGIN": "https://dashboard.example.com"}))
		assert.Equal(t, "https://a.example.com,https://b.example.com",
			resolveCompose(t, cors, map[string]string{
				"DASHBOARD_ORIGIN":     "https://dashboard.example.com",
				"CORS_ALLOWED_ORIGINS": "https://a.example.com,https://b.example.com",
			}))
		assert.Equal(t, "https://dashboard.example.com", resolveCompose(t, selfhost["strait-app"].Environment["BETTER_AUTH_URL"],
			map[string]string{"DASHBOARD_ORIGIN": "https://dashboard.example.com"}), "the dashboard origin sets both sides")
	})
}

// resolveCompose expands the ${NAME:-default} and ${NAME} forms a compose value uses, with env
// as the variables of .env.selfhost. A default may hold another reference.
func resolveCompose(t *testing.T, value string, env map[string]string) string {
	t.Helper()
	var out strings.Builder
	for i := 0; i < len(value); i++ {
		if !strings.HasPrefix(value[i:], "${") {
			out.WriteByte(value[i])
			continue
		}
		depth, end := 0, -1
		for j := i; j < len(value) && end < 0; j++ {
			switch {
			case strings.HasPrefix(value[j:], "${"):
				depth++
				j++
			case value[j] == '}':
				depth--
				if depth == 0 {
					end = j
				}
			}
		}
		require.GreaterOrEqual(t, end, 0, "unterminated reference in %q", value)
		name, fallback, hasDefault := strings.Cut(value[i+2:end], ":-")
		require.NotContains(t, name, ":", "only the default form is resolved: %q", value)
		if got := env[name]; got != "" {
			out.WriteString(got)
		} else if hasDefault {
			out.WriteString(resolveCompose(t, fallback, env))
		}
		i = end
	}
	return out.String()
}

// The self-hosted server connects as roles that are not the database owner,
// which only the migrations and the role setup use.
func requireSelfhostDatabaseRoles(t *testing.T, base, selfhost string) {
	t.Helper()

	const owner = "postgres://strait:"
	const required = "?run ./packages/scripts/selfhost-init.sh}"
	server := indentedBlock(selfhost, "  strait:", "  ")
	requireContains(t, server, "DATABASE_URL: postgres://strait_app:${STRAIT_APP_DB_PASSWORD:"+required)
	requireContains(t, server, "DATABASE_PURGE_URL: postgres://strait_purge:${STRAIT_PURGE_DB_PASSWORD:"+required)
	require.NotContains(t, server, owner)
	requireServiceDependency(t, selfhost, "strait:", "strait-roles:", "condition: service_completed_successfully")

	requireContains(t, base, "DATABASE_URL: "+owner+"${POSTGRES_PASSWORD:-strait}@postgres")
	requireContains(t, base, "POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-strait}")
	require.NotContains(t, indentedBlock(selfhost, "  strait-migrate:", "  "), "DATABASE_URL:",
		"migrations keep the owner")

	roles := indentedBlock(selfhost, "  strait-roles:", "  ")
	requireContains(t, roles, "PGUSER: strait\n")
	requireContains(t, roles, "ON_ERROR_STOP=1")
	requireContains(t, roles, "./packages/configs/selfhost-roles.sql:")
	requireServiceDependency(t, selfhost, "strait-roles:", "strait-migrate:", "condition: service_completed_successfully")

	script := readRepoFile(t, "../../../../packages/configs/selfhost-roles.sql")
	for _, want := range []string{
		"ALTER ROLE strait_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
		"ALTER ROLE strait_purge LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
		"SELECT strait_grant_app_role('strait_app');",
		"SELECT record_grant_purge_role('strait_purge');",
		"ALTER ROLE strait_dashboard LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
		"SELECT strait_setup_dashboard_role('strait_dashboard');",
	} {
		requireContains(t, script, want)
	}
	require.NotContains(t, script, "GRANT strait_purge", "the server must not inherit the delete")
	// DB-025: a default would hand every session a scope it never asked for. The
	// reset removes the one earlier versions of this script set.
	requireContains(t, script, "ALTER ROLE strait_app RESET app.current_project_id;")
	require.NotContains(t, script, " SET app.current_project_id")
	require.NotContains(t, script, "app.platform_scope", "the server asks for the platform scope itself")

	// The dashboard connects as its own role. TestSelfhostComposeSecretsStayOnTheirSide
	// checks that it is given none of the other credentials.
	dashboard := indentedBlock(selfhost, "x-dashboard-env: &dashboard-env", "")
	requireContains(t, dashboard, "AUTH_DATABASE_URL: postgres://strait_dashboard:${STRAIT_DASHBOARD_DB_PASSWORD:"+required)
	require.NotContains(t, selfhost, "AUTH_DATABASE_URL: "+owner)
	for _, service := range []string{"  strait-app-migrate:", "  strait-app:"} {
		block := indentedBlock(selfhost, service, "  ")
		requireContains(t, block, "<<: *dashboard-env")
		require.NotContains(t, block, "AUTH_DATABASE_URL:", service)
	}
	requireServiceDependency(t, selfhost, "strait-app-migrate:", "strait-roles:", "condition: service_completed_successfully")

	initScript := readRepoFile(t, "../../../../packages/scripts/selfhost-init.sh")
	for _, name := range []string{
		"POSTGRES_PASSWORD", "STRAIT_APP_DB_PASSWORD", "STRAIT_PURGE_DB_PASSWORD", "STRAIT_DASHBOARD_DB_PASSWORD",
	} {
		requireContains(t, initScript, name+"=$(gen_hex)")
	}
}

func readRepoFile(t *testing.T, path string) string {
	t.Helper()

	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	return string(raw)
}

func requireContains(t *testing.T, source, want string) {
	t.Helper()
	require.Contains(t, source, want)
}

func requireServiceDependency(t *testing.T, source, service, dependency, condition string) {
	t.Helper()

	serviceBlock := indentedBlock(source, "  "+service, "  ")
	require.NotEmpty(t,
		serviceBlock,
	)

	dependencyBlock := indentedBlock(serviceBlock, "      "+dependency, "      ")
	require.NotEmpty(t,
		dependencyBlock,
	)
	require.Contains(t, dependencyBlock, condition)
}

func indentedBlock(source, header, siblingIndent string) string {
	lines := strings.Split(source, "\n")
	start := -1
	for i, line := range lines {
		if line == header {
			start = i
			break
		}
	}
	if start == -1 {
		return ""
	}

	end := len(lines)
	for i := start + 1; i < len(lines); i++ {
		line := lines[i]
		if strings.HasPrefix(line, siblingIndent) && !strings.HasPrefix(line, siblingIndent+" ") {
			end = i
			break
		}
	}
	return strings.Join(lines[start:end], "\n")
}

// The PostgreSQL service every compose stack inherits runs on the settings internal/pgtuning
// recommends, so the stack a person starts is the one the guide measured.
func TestComposePostgresRunsOnRecommendedSettings(t *testing.T) {
	t.Parallel()

	var file struct {
		Services map[string]struct {
			Command []string `yaml:"command"`
		} `yaml:"services"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(readRepoFile(t, "../../../../docker-compose.base.yml")), &file))
	command := file.Services["postgres"].Command
	require.NotEmpty(t, command)

	set := map[string]string{}
	for i, arg := range command {
		if arg != "-c" || i+1 >= len(command) {
			continue
		}
		name, value, ok := strings.Cut(command[i+1], "=")
		require.True(t, ok, "%q is not name=value", command[i+1])
		set[name] = value
	}

	// A setting at the server's default needs no flag, and the default of these two is the
	// recommendation.
	atDefault := map[string]bool{"fsync": true, "full_page_writes": true, "synchronous_commit": true, "autovacuum": true}
	for _, s := range pgtuning.Recommended() {
		value, given := set[s.Name]
		if !given {
			assert.True(t, atDefault[s.Name], "docker-compose.base.yml does not set %s to %s", s.Name, s.Value)
			continue
		}
		assert.True(t, s.Matches(value, ""), "%s=%s in docker-compose.base.yml differs from the recommendation %s", s.Name, value, s.Value)
	}
}

// The local stack runs the server as the application role, as an install does,
// so /health is not degraded and row level security applies while developing.
// Migrations keep the owner of the base file.
func TestDevComposeRunsTheServerAsTheAppRole_CFG070(t *testing.T) {
	t.Parallel()
	dev := readRepoFile(t, "../../docker-compose.yml")

	server := indentedBlock(dev, "  strait:", "  ")
	requireContains(t, server, "DATABASE_URL: postgres://strait_app:")
	requireContains(t, server, "DATABASE_PURGE_URL: postgres://strait_purge:")
	requireServiceDependency(t, dev, "strait:", "strait-roles:", "condition: service_completed_successfully")
	require.NotContains(t, indentedBlock(dev, "  strait-migrate:", "  "), "DATABASE_URL:")

	roles := indentedBlock(dev, "  strait-roles:", "  ")
	requireContains(t, roles, "./packages/configs/selfhost-roles.sql:")
	requireContains(t, roles, "ON_ERROR_STOP=1")
	requireServiceDependency(t, dev, "strait-roles:", "strait-migrate:", "condition: service_completed_successfully")
}
