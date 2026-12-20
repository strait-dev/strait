//go:build integration

package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

const (
	serverStartTimeout = time.Minute
	serverStopTimeout  = 30 * time.Second

	internalSecret = "conformance-internal-secret-0123456789"
	encryptionKey  = "0123456789abcdef0123456789abcdef"
)

// buildServer builds the strait binary. releases replaces releases.json when it is set, which is
// how a server with a second protocol release runs before there is one.
func buildServer(t *testing.T, releases string) string {
	t.Helper()
	dir := t.TempDir()
	binary := filepath.Join(dir, "strait")
	// The tag changes nothing in the binary. With it the build takes the packages from the cache
	// the test itself was built from.
	args := []string{"build", "-tags", "integration", "-o", binary}
	if releases != "" {
		protocolDir, err := exec.CommandContext(t.Context(), "go", "list", "-f", "{{.Dir}}", "strait/internal/workers/protocol").Output()
		require.NoError(t, err)
		list, overlay := filepath.Join(dir, "releases.json"), filepath.Join(dir, "overlay.json")
		require.NoError(t, os.WriteFile(list, []byte(releases), 0o600))
		replace, err := json.Marshal(map[string]map[string]string{"Replace": {
			filepath.Join(strings.TrimSpace(string(protocolDir)), "releases.json"): list,
		}})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(overlay, replace, 0o600))
		args = append(args, "-overlay", overlay)
	}
	out, err := exec.CommandContext(t.Context(), "go", append(args, "strait/cmd/strait")...).CombinedOutput()
	require.NoError(t, err, "build strait: %s", out)
	return binary
}

// deployments are the processes a worker may meet behind one address, the one that migrates the
// database first.
var deployments = map[string][]string{
	"one process":                     {"all"},
	"an api, an engine and a gateway": {"api", "engine", "gateway"},
}

// startServer runs the binary once for each mode, on a database of its own, and returns the server
// they make with a project and an API key. Everything a session does with it goes over the network.
func startServer(t *testing.T, binary string, modes ...string) Server {
	t.Helper()
	ctx := context.Background()
	env, err := testutil.SetupSharedTestEnv(ctx, "../../../migrations", "conformance")
	require.NoError(t, err)
	t.Cleanup(func() { env.Cleanup(context.Background()) })

	httpPort, grpcPort := testutil.FreePort(t), testutil.FreePort(t)
	environment := os.Environ()
	for name, value := range map[string]string{
		"DATABASE_URL":                emptyDatabase(t, env.DB),
		"REDIS_URL":                   fmt.Sprintf("redis://%s/%d", env.Redis.Addr, env.Redis.DB),
		"INTERNAL_SECRET":             internalSecret,
		"JWT_SIGNING_KEY":             "conformance-jwt-signing-key-0123456789",
		"ENCRYPTION_KEY":              encryptionKey,
		"SECRET_ENCRYPTION_KEY":       encryptionKey,
		"STRAIT_ENV":                  "development",
		"PORT":                        strconv.Itoa(httpPort),
		"GRPC_ENABLED":                "true",
		"GRPC_BIND_ADDR":              "127.0.0.1",
		"GRPC_PORT":                   strconv.Itoa(grpcPort),
		"GRPC_ALLOW_PLAINTEXT":        "true",
		"POLLER_INTERVAL":             "100ms",
		"DB_MAX_CONNS":                "20",
		"DB_MIN_CONNS":                "2",
		"LOG_LEVEL":                   "warn",
		"WORKER_DRAIN_TIMEOUT":        "10s",
		"RATE_LIMIT_REQUESTS":         "0",
		"TRIGGER_RATE_LIMIT_REQUESTS": "0",
	} {
		environment = append(environment, name+"="+value)
	}
	baseURL := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(httpPort))
	for _, mode := range modes {
		opsPort, ready := strconv.Itoa(testutil.FreePort(t)), baseURL+"/health/ready"
		if mode == "engine" || mode == "gateway" {
			ready = "http://" + net.JoinHostPort("127.0.0.1", opsPort) + "/readyz"
		}
		startProcess(t, binary, mode, append(slices.Clone(environment), "OPS_BIND_ADDR=127.0.0.1", "OPS_PORT="+opsPort), ready)
	}
	server := Server{
		GRPCAddr:  net.JoinHostPort("127.0.0.1", strconv.Itoa(grpcPort)),
		BaseURL:   baseURL,
		ProjectID: publicid.Encode(domain.IDPrefixProject, domain.NewIDString()),
	}
	server.APIKey = createAPIKey(t, server)
	return server
}

// startProcess runs the binary until the test ends, and returns once ready answers.
func startProcess(t *testing.T, binary, mode string, environment []string, ready string) {
	t.Helper()
	var log bytes.Buffer
	process := exec.Command(binary, "--mode", mode) //nolint:noctx // SIGTERM ends it, so that it drains
	process.Stdout, process.Stderr, process.Env = &log, &log, environment
	require.NoError(t, process.Start())
	ended := make(chan struct{})
	waiter := tasks.New(t)
	waiter.Go(func() {
		defer close(ended)
		_ = process.Wait() // A server that a signal stops exits with 1.
	})
	t.Cleanup(func() {
		_ = process.Process.Signal(syscall.SIGTERM)
		select {
		case <-ended:
		case <-time.After(serverStopTimeout):
			_ = process.Process.Kill()
			assert.Fail(t, "the server did not stop", mode)
		}
		waiter.Wait()
		if t.Failed() {
			t.Logf("%s log:\n%s", mode, log.String())
		}
	})

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ready, http.NoBody)
		require.NoError(c, err)
		resp, err := http.DefaultClient.Do(req)
		if assert.NoError(c, err) {
			_ = resp.Body.Close()
			assert.Equal(c, http.StatusOK, resp.StatusCode)
		}
	}, serverStartTimeout, 100*time.Millisecond, "the %s process did not become ready", mode)
}

// emptyDatabase makes a database for the server to migrate itself, as a deployment does.
func emptyDatabase(t *testing.T, db *testutil.TestDB) string {
	t.Helper()
	name := "strait_conformance_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err := db.Pool.Exec(t.Context(), "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Pool.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
		assert.NoError(t, err)
	})
	u, err := url.Parse(db.ConnStr)
	require.NoError(t, err)
	u.Path = "/" + name
	return u.String()
}

func createAPIKey(t *testing.T, server Server) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"project_id": server.ProjectID, "name": "conformance", "expires_in_days": 1,
		"scopes": []string{"workers:connect", "workers:read", "jobs:read", "jobs:write", "jobs:trigger", "runs:read"},
	})
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.BaseURL+"/v2/api-keys", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Secret", internalSecret)
	req.Header.Set("X-Project-Id", server.ProjectID)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var key struct {
		Key    string `json:"key"`
		Detail string `json:"detail"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&key))
	require.Equal(t, http.StatusCreated, resp.StatusCode, key.Detail)
	return key.Key
}
