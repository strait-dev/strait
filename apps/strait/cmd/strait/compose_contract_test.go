package main

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestComposeRuntimeContract(t *testing.T) {
	t.Parallel()

	base := readRepoFile(t, "../../../../docker-compose.base.yml")
	for _, want := range []string{
		"REDIS_URL: redis://redis:6379",
		"ENCRYPTION_KEY: ${ENCRYPTION_KEY:-",
		"redis:",
		"image: redis:8-alpine",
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
	for _, name := range []string{"INTERNAL_SECRET", "JWT_SIGNING_KEY", "ENCRYPTION_KEY"} {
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
		"- \"16379:6379\"",
		"STRAIT_ENV: development",
	} {
		requireContains(t, dev, want)
	}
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

	// The dashboard connects as its own role and is given none of the other
	// credentials that its env file carries.
	dashboard := indentedBlock(selfhost, "x-dashboard-env: &dashboard-env", "")
	requireContains(t, dashboard, "AUTH_DATABASE_URL: postgres://strait_dashboard:${STRAIT_DASHBOARD_DB_PASSWORD:"+required)
	require.NotContains(t, selfhost, "AUTH_DATABASE_URL: "+owner)
	for _, name := range []string{
		"POSTGRES_PASSWORD", "STRAIT_APP_DB_PASSWORD", "STRAIT_PURGE_DB_PASSWORD", "STRAIT_DASHBOARD_DB_PASSWORD",
		"DATABASE_URL", "DATABASE_DIRECT_URL", "DATABASE_PURGE_URL",
		"JWT_SIGNING_KEY", "ENCRYPTION_KEY", "SECRET_ENCRYPTION_KEY",
	} {
		requireContains(t, dashboard, "\n  "+name+`: ""`)
	}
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
