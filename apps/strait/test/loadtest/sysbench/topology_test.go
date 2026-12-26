package main

import (
	"context"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeServerEnv makes the test binary act as a Strait binary, so a topology starts real processes
// without building one. Its value is which binary it acts as.
const fakeServerEnv = "SYSBENCH_FAKE_SERVER"

const (
	// fakeToday has the modes api, engine, gateway and all.
	fakeToday = "today"
	// fakeOlder has the modes api, worker and all, and its worker listens nowhere.
	fakeOlder = "older"
	// fakeBroken is fakeToday with an engine that dies while it starts.
	fakeBroken = "broken"
)

// fakeEnv is the environment of a fake server of that kind. startServer passes a process only the
// environment it is given, so under go test -cover the copy of the test binary has no GOCOVERDIR
// and the runtime prints a warning as it exits, after the last line the fake writes. A folder of
// its own keeps the last line of the log the fake's.
func fakeEnv(t *testing.T, kind string) map[string]string {
	t.Helper()
	return map[string]string{fakeServerEnv: kind, "GOCOVERDIR": t.TempDir()}
}

func TestMain(m *testing.M) {
	if kind := os.Getenv(fakeServerEnv); kind != "" {
		os.Exit(fakeServer(kind, os.Getenv("MODE")))
	}
	os.Exit(m.Run())
}

// fakeServer answers health checks where the binary of that kind does, until it is asked to stop.
func fakeServer(kind, mode string) int {
	older := kind == fakeOlder
	switch {
	case older && (mode == modeEngine || mode == modeGateway):
		fmt.Printf("config: invalid mode %q: must be api, worker, or all\n", mode)
		return 1
	case !older && mode == "worker":
		fmt.Println("config: mode worker was renamed to engine")
		return 1
	case kind == fakeBroken && mode == modeEngine:
		fmt.Println("no database")
		return 1
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM)
	port, path := os.Getenv("PORT"), "/health"
	if mode == modeEngine || mode == modeGateway {
		port, path = os.Getenv("OPS_PORT"), "/readyz"
	}
	if mode != "worker" {
		listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:"+port)
		if err != nil {
			fmt.Println(err)
			return 1
		}
		mux := http.NewServeMux()
		mux.HandleFunc(path, func(http.ResponseWriter, *http.Request) {})
		go func() { _ = http.Serve(listener, mux) }()
	}
	fmt.Println("started as " + mode)
	<-stop
	fmt.Println("stopped")
	return 0
}

func TestParseTopology(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-039 a list names how many processes of each mode a server has", func(t *testing.T) {
		t.Parallel()

		got, err := parseTopology("engine=3, gateway=1,api=2")

		require.NoError(t, err)
		assert.Equal(t, "engine=3,gateway=1,api=2", got.String())
		assert.Equal(t, []string{"api", "engine", "engine", "engine", "gateway", "api"}, got.modes(),
			"one process that serves the API starts first, because it applies the migrations")
	})

	refused := map[string]string{
		"not mode=count":      "api",
		"an unknown mode":     "api=1,engine=1,scheduler=1",
		"the old mode name":   "api=1,worker=1",
		"a count of zero":     "api=1,engine=0",
		"a count of words":    "api=one,engine=1",
		"the same mode twice": "api=1,engine=1,api=2",
		"nobody to serve":     "engine=1",
		"nobody to run jobs":  "api=1,gateway=1",
		"an empty list":       "",
	}
	for name, list := range refused {
		t.Run("LOAD-039 refuses "+name, func(t *testing.T) {
			t.Parallel()

			_, err := parseTopology(list)

			assert.Error(t, err)
		})
	}

	t.Run("LOAD-039 a run with no topology is one process", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, []string{"all"}, scale{}.topology().modes())
	})
}

func TestStartServer(t *testing.T) {
	t.Parallel()

	self, err := os.Executable()
	require.NoError(t, err)
	shape, err := parseTopology("api=1,engine=1,gateway=1")
	require.NoError(t, err)

	tests := map[string]struct {
		kind  string
		modes []string
	}{
		"LOAD-039 a topology starts and stops one process of each mode": {
			kind: fakeToday, modes: []string{"api", "engine", "gateway"},
		},
		"LOAD-039 a binary that predates the modes runs them under their older names": {
			kind: fakeOlder, modes: []string{"api", "worker", "api"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			srv, err := startServer(t.Context(), self, "fake", "db", t.TempDir(), shape, fakeEnv(t, tc.kind))
			require.NoError(t, err)
			t.Cleanup(srv.stop)

			require.Len(t, srv.procs, 3)
			ports := map[string]bool{}
			for i, p := range srv.procs {
				assert.Equal(t, tc.modes[i], p.mode)
				maps.Copy(ports, map[string]bool{p.url: true, p.opsURL: true, p.grpcAddr: true})
			}
			assert.Len(t, ports, 9, "every process has its own ports")
			assert.Equal(t, []string{srv.procs[0].url}, srv.apis, "only the api process takes API calls")
			assert.Equal(t, srv.procs[0].url, srv.URL)
			assert.Equal(t, srv.procs[2].grpcAddr, srv.grpcAddr(), "worker streams go to the gateway")
			assert.Positive(t, srv.rssKB(), "the memory of the server is that of its processes")

			srv.stop()

			for _, p := range srv.procs {
				assert.Contains(t, tail(p.logPath, 1), "stopped", "%s shut down by itself", p.mode)
				assert.Equal(t, 0, p.cmd.ProcessState.ExitCode(), p.mode)
			}
		})
	}

	t.Run("LOAD-039 a process that does not start takes the others down", func(t *testing.T) {
		t.Parallel()

		logs := t.TempDir()

		_, err := startServer(t.Context(), self, "fake", "db", logs, shape, fakeEnv(t, fakeBroken))

		require.ErrorContains(t, err, "no database")
		assert.Contains(t, tail(filepath.Join(logs, "fake-db.log"), 1), "stopped", "the api process is not left running")
	})

	t.Run("LOAD-039 callers are spread over the processes that serve the API", func(t *testing.T) {
		t.Parallel()

		two, err := parseTopology("api=2,engine=1")
		require.NoError(t, err)
		srv, err := startServer(t.Context(), self, "fake", "db", t.TempDir(), two, fakeEnv(t, fakeToday))
		require.NoError(t, err)
		t.Cleanup(srv.stop)

		require.Len(t, srv.apis, 2)
		assert.NotEqual(t, srv.apiURL(0), srv.apiURL(1))
		assert.Equal(t, srv.apiURL(0), srv.apiURL(2))
	})

	t.Run("LOAD-039 stop returns once every process has exited", func(t *testing.T) {
		t.Parallel()

		srv, err := startServer(t.Context(), self, "fake", "db", t.TempDir(), singleProcess, fakeEnv(t, fakeToday))
		require.NoError(t, err)

		began := time.Now()
		srv.stop()

		assert.Less(t, time.Since(began), stopTimeout)
		_, err = (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", srv.URL[len("http://"):])
		assert.Error(t, err, "the port is free again")
	})
}
