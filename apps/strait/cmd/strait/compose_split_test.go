package main

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"strait/internal/config"
)

type splitService struct {
	Profiles    []string           `yaml:"profiles"`
	Command     []string           `yaml:"command"`
	Ports       []string           `yaml:"ports"`
	Environment map[string]*string `yaml:"environment"`
}

func readSplitServices(t *testing.T, path string) map[string]splitService {
	t.Helper()
	var file struct {
		Services map[string]splitService `yaml:"services"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(readRepoFile(t, path)), &file))
	return file.Services
}

// WRK-220: the split profile runs one process of each mode with the settings of
// the one process stack.
func TestWRK220_SelfhostSplitProfile(t *testing.T) {
	t.Parallel()
	base := readSplitServices(t, "../../../../docker-compose.base.yml")
	selfhost := readSplitServices(t, "../../../../docker-compose.selfhost.yml")

	connections := 0
	for _, mode := range []string{config.ModeAPI, config.ModeEngine, config.ModeGateway} {
		name := "strait-" + mode
		require.Contains(t, base, name)
		require.Contains(t, selfhost, name)
		assert.Equal(t, []string{"split"}, base[name].Profiles, name)
		assert.Equal(t, []string{"serve", "--mode", mode}, base[name].Command, name)
		// The container's health check reads MODE to find the listener.
		assert.Equal(t, mode, *base[name].Environment["MODE"], name)
		for setting := range selfhost["strait"].Environment {
			assert.Contains(t, selfhost[name].Environment, setting, name)
		}
		size, err := strconv.Atoi(resolveCompose(t, *base[name].Environment["DB_MAX_CONNS"], nil))
		require.NoError(t, err)
		connections += size
	}
	assert.Less(t, connections, 80, "the database allows 100, and the dashboard and migrations connect too")

	// Only the process that purges projects can delete the Record.
	assert.Equal(t, selfhost["strait"].Environment["DATABASE_PURGE_URL"], selfhost["strait-engine"].Environment["DATABASE_PURGE_URL"])
	assert.Empty(t, *selfhost["strait-api"].Environment["DATABASE_PURGE_URL"])
	assert.Empty(t, *selfhost["strait-gateway"].Environment["DATABASE_PURGE_URL"])

	// The ops listener and the plaintext gRPC port stay inside the stack.
	assert.Equal(t, []string{"8080:8080"}, selfhost["strait-api"].Ports)
	for _, name := range []string{"strait-engine", "strait-gateway"} {
		assert.Empty(t, append(base[name].Ports, selfhost[name].Ports...), name)
	}

	// What the server waits for starts in both profiles.
	for _, name := range []string{"postgres", "redis", "strait-migrate"} {
		assert.Equal(t, []string{"core", "split"}, base[name].Profiles, name)
	}
	assert.Equal(t, []string{"core", "split"}, selfhost["strait-roles"].Profiles)
	assert.Equal(t, 1, strings.Count(readRepoFile(t, "../../Dockerfile"), "EXPOSE 8080 8081 50051"))
}
