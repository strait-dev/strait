//go:build integration || crash

package stack

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"maps"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/leonardomso/tick"

	"strait/internal/testutil"
)

// trueValue is how a flag is set in a header or a process environment.
const trueValue = "true"

// Random bytes behind each hex value, which has twice as many characters.
const (
	encryptionKeyBytes = 16
	secretBytes        = 32
)

// BinaryEnv names an environment variable that points at a prebuilt strait
// binary. When unset, the harness builds one with -tags crash. The crash tag only
// arms kill points that a process's environment names (internal/crashpoint), so a
// stack that arms none runs the binary as shipped; one build serves the crash
// harness and the journeys.
const BinaryEnv = "STRAIT_CRASH_BINARY"

// LeaseEnv names an environment variable that picks the claim lease timings of
// every process. Unset or "short" keeps the harness timings (stale threshold
// 4 s, reaper interval 1 s), which keep recovery tests fast. "production" uses
// the shipped stale threshold and reaper interval (productionLeaseEnv), so a
// takeover is measured as a default deployment sees it. A test that sets its own
// lease in Config.Env keeps it in both modes.
const LeaseEnv = "STRAIT_CRASH_LEASE"

// LeaseProduction is the LeaseEnv value that selects the shipped timings.
const LeaseProduction = "production"

// ProductionLeaseEnv restores the shipped lease timings (config defaults and
// .env.example) over the harness's short ones. Callers must not change it.
var ProductionLeaseEnv = map[string]string{
	"HEARTBEAT_INTERVAL":      "5s",
	"WORKER_DB_SYNC_INTERVAL": "15s",
	"STALE_THRESHOLD":         "20s",
	"REAPER_INTERVAL":         "30s",
	"POLLER_INTERVAL":         "1s",
}

var (
	binaryOnce sync.Once
	binaryPath string
	binaryDir  string
	errBinary  error
)

// RemoveBuiltBinaries deletes the binaries the harness built into temporary
// directories, for TestMain. A binary named by BinaryEnv is not the harness's
// to delete.
func RemoveBuiltBinaries() {
	if binaryDir != "" {
		_ = os.RemoveAll(binaryDir)
	}
	clockBuildDirs.removeAll()
}

// Binary returns the path of a strait binary built with -tags crash, so kill
// points are armed. The build runs once per test binary.
func Binary(tb testing.TB) string {
	tb.Helper()
	binaryOnce.Do(func() {
		if p := os.Getenv(BinaryEnv); p != "" {
			binaryPath = p
			return
		}
		dir, err := os.MkdirTemp("", "strait-crash-bin-") //nolint:usetesting // the binary outlives this test; TestMain removes it
		if err != nil {
			errBinary = fmt.Errorf("create binary dir: %w", err)
			return
		}
		binaryDir = dir
		binaryPath = filepath.Join(dir, "strait")
		cmd := exec.CommandContext(context.Background(), "go", "build", "-tags", "crash", "-o", binaryPath, "strait/cmd/strait")
		out, err := cmd.CombinedOutput()
		if err != nil {
			errBinary = fmt.Errorf("build strait with -tags crash: %w\n%s", err, out)
		}
	})
	if errBinary != nil {
		tb.Fatalf("stack: %v", errBinary)
	}
	return binaryPath
}

// Config describes a stack.
type Config struct {
	// Processes are started in order. The default is one API process and two
	// engine processes.
	Processes []ProcessSpec
	// Env is added to every process, after the harness defaults.
	Env map[string]string
	// Endpoint configures the fake customer endpoint.
	Endpoint EndpointConfig
	// ReadyTimeout bounds each process start. The default is 60 s.
	ReadyTimeout time.Duration
	// Name names the stack's shared containers' namespace, its database and its
	// project ("strait_<name>_..." and "proj-<name>-..."). The default is "stack".
	Name string
	// Postgres, when set, is the server the stack's database lives on in place
	// of the shared container (the crash harness's StartOnPair).
	Postgres *testutil.TestDB
	// Transport carries the harness's own requests to the API. The default is
	// http.DefaultTransport; the crash harness and the journeys pass one that
	// gives the API's ids their public form.
	Transport http.RoundTripper
}

// defaultName is Config.Name when a test sets none.
const defaultName = "stack"

func (c Config) name() string {
	if c.Name == "" {
		return defaultName
	}
	return c.Name
}

// dependencies brings up the Postgres and Redis of a stack.
func (c Config) dependencies(ctx context.Context, migrations string) (*testutil.TestEnv, error) {
	if c.Postgres == nil {
		return testutil.SetupSharedTestEnv(ctx, migrations, c.name())
	}
	redis, err := testutil.SetupSharedTestRedis(ctx, c.name())
	if err != nil {
		return nil, err
	}
	return &testutil.TestEnv{DB: c.Postgres, Redis: redis}, nil
}

// APIName is the name of the API process in every split stack.
const APIName = "api"

// DefaultProcesses is one API process and two engine processes.
func DefaultProcesses() []ProcessSpec {
	return []ProcessSpec{
		{Name: APIName, Mode: ModeAPI},
		{Name: "engine-1", Mode: ModeEngine},
		{Name: "engine-2", Mode: ModeEngine},
	}
}

// Stack is a running strait deployment: Postgres and Redis from
// testcontainers, a fake customer endpoint, and the strait
// processes. Every stack has its own database and project.
type Stack struct {
	tb        testing.TB
	env       *testutil.TestEnv
	name      string
	procs     []*Process
	byName    map[string]*Process
	stopOnce  sync.Once
	closeMu   sync.Mutex
	closers   []func()
	http      *http.Client
	projectID string
	dbName    string
	dbURL     string
	// appURL is dbURL as the application role, which the processes use.
	appURL string
	// internalSecret authenticates the harness against the API through the
	// internal management secret flow. Every secret is random per stack.
	internalSecret string

	// DB is a pool on the stack database for invariant checks.
	DB *pgxpool.Pool
	// Endpoint is the fake customer endpoint jobs dispatch to.
	Endpoint *Endpoint

	// endpoints is Endpoint and every endpoint NewEndpoint made; the
	// invariant check counts the effects and calls of all of them.
	endpointMu sync.Mutex
	endpoints  []*Endpoint
}

// NewEndpoint starts another fake customer endpoint, for a job that needs its
// own answers, latency, or hold. It closes with the stack, and the invariant
// check counts its calls and effects with the default endpoint's.
func (s *Stack) NewEndpoint(cfg EndpointConfig) *Endpoint {
	e := newEndpoint(cfg)
	s.endpointMu.Lock()
	s.endpoints = append(s.endpoints, e)
	s.endpointMu.Unlock()
	s.AddCloser(e.close)
	return e
}

// Start brings a stack up and registers Stop with tb.Cleanup. It fails the
// test when a dependency or a process does not come up.
//
//nolint:contextcheck,cyclop,gocognit,gocyclo,maintidx,nolintlint // test harness: the stack outlives any one context, and its bring-up reads top to bottom
func Start(tb testing.TB, cfg Config) *Stack {
	tb.Helper()
	binary := Binary(tb)
	ctx := context.Background()

	env, err := cfg.dependencies(ctx, MigrationsPath(tb))
	if err != nil {
		tb.Fatalf("stack: setup postgres and redis: %v", err)
	}
	transport := cfg.Transport
	if transport == nil {
		transport = http.DefaultTransport //nolint:forbidigo // the harness calls its own processes on loopback, which the SSRF guard would refuse
	}
	s := &Stack{
		tb:        tb,
		env:       env,
		name:      cfg.name(),
		byName:    make(map[string]*Process),
		http:      &http.Client{Timeout: 10 * time.Second, Transport: transport},
		projectID: testutil.ID("proj-" + cfg.name() + "-" + uuid.NewString()),

		internalSecret: RandomSecret(),
	}
	s.Endpoint = newEndpoint(cfg.Endpoint)
	s.endpoints = []*Endpoint{s.Endpoint}
	tb.Cleanup(s.Stop)
	if err := s.createDatabase(ctx); err != nil {
		tb.Fatalf("stack: %v", err)
	}

	specs := cfg.Processes
	if len(specs) == 0 {
		specs = DefaultProcesses()
	}
	readyWait := cfg.ReadyTimeout
	if readyWait <= 0 {
		readyWait = processReadyWait
	}
	base := s.baseEnv()
	if err := s.prepareDatabase(ctx, binary, base); err != nil {
		tb.Fatalf("stack: %v", err)
	}
	switch lease := os.Getenv(LeaseEnv); lease {
	case "", "short":
	case LeaseProduction:
		maps.Copy(base, ProductionLeaseEnv)
	default:
		tb.Fatalf("stack: %s=%q is not \"short\" or %q", LeaseEnv, lease, LeaseProduction)
	}
	maps.Copy(base, cfg.Env)
	for _, spec := range specs {
		if _, dup := s.byName[spec.Name]; dup || spec.Name == "" {
			tb.Fatalf("stack: process name %q is empty or repeated", spec.Name)
		}
		port, err := FreePort()
		if err != nil {
			tb.Fatalf("stack: %v", err)
		}
		p := NewProcess(binary, spec, port, base, readyWait)
		s.procs = append(s.procs, p)
		s.byName[spec.Name] = p
	}
	// Start one process alone first, so a broken build or configuration fails
	// once and not in every process.
	if err := s.procs[0].Start(ctx); err != nil {
		tb.Fatalf("stack: %v\n%s", err, strings.Join(s.procs[0].LogTail(), "\n"))
	}
	s.DB, err = OpenCheckerPool(ctx, s.dbURL)
	if err != nil {
		tb.Fatalf("stack: %v", err)
	}
	// Every process is tried, so the failure shows the log of each one that did not start.
	if _, err := tick.MapAll(ctx, tick.NoLimit, "start process", s.procs[1:], func(ctx context.Context, p *Process) (tick.None, error) {
		if err := p.Start(ctx); err != nil {
			return tick.None{}, fmt.Errorf("%w\n%s", err, strings.Join(p.LogTail(), "\n"))
		}
		return tick.None{}, nil
	}); err != nil {
		tb.Fatalf("stack: %v", err)
	}
	return s
}

// ProjectID is the project every job of this stack belongs to.
func (s *Stack) ProjectID() string { return s.projectID }

// Process returns the process with this name, or nil.
func (s *Stack) Process(name string) *Process { return s.byName[name] }

// Processes returns every process in start order.
func (s *Stack) Processes() []*Process {
	out := make([]*Process, len(s.procs))
	copy(out, s.procs)
	return out
}

// Stop kills every process, runs the closers of the helpers built on the
// stack, and releases the stack's dependencies. When the test failed it logs
// each process's last lines. It is safe to call more than once.
func (s *Stack) Stop() {
	s.stopOnce.Do(func() {
		for _, p := range s.procs {
			_ = p.Kill()
			s.close("the log reader of "+p.Name(), p.life.Wait)
		}
		if s.DB != nil {
			s.checkNoUnscopedAccess(context.Background())
		}
		s.closeMu.Lock()
		closers := slices.Clone(s.closers)
		s.closeMu.Unlock()
		for _, fn := range slices.Backward(closers) {
			s.close("a helper", fn)
		}
		if s.tb.Failed() {
			for _, p := range s.procs {
				s.tb.Logf("process %s (%d starts), last log lines:\n%s", p.Name(), p.Starts(), strings.Join(p.LogTail(), "\n"))
			}
		}
		s.Endpoint.close()
		if s.DB != nil {
			s.DB.Close()
		}
		if s.dbName != "" {
			if _, err := s.env.DB.Pool.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{s.dbName}.Sanitize()+" WITH (FORCE)"); err != nil {
				s.tb.Logf("stack: drop database %s: %v", s.dbName, err)
			}
		}
		s.env.Cleanup(context.Background())
	})
}

// TB is the test the stack was started for.
func (s *Stack) TB() testing.TB { return s.tb }

// Dependencies are the Postgres and Redis the stack runs on.
func (s *Stack) Dependencies() *testutil.TestEnv { return s.env }

// HTTPClient is the client the harness's own requests to the API go through.
func (s *Stack) HTTPClient() *http.Client { return s.http }

// InternalSecret authenticates the harness against the API through the internal
// management secret flow.
func (s *Stack) InternalSecret() string { return s.internalSecret }

// DatabaseName is the name of the stack's database.
func (s *Stack) DatabaseName() string { return s.dbName }

// DatabaseURL connects to the stack's database as its owner.
func (s *Stack) DatabaseURL() string { return s.dbURL }

// AppDatabaseURL connects to the stack's database as the application role, as
// the processes do.
func (s *Stack) AppDatabaseURL() string { return s.appURL }

// Endpoints returns the default endpoint and every endpoint made since.
func (s *Stack) Endpoints() []*Endpoint {
	s.endpointMu.Lock()
	defer s.endpointMu.Unlock()
	return slices.Clone(s.endpoints)
}

// AddCloser registers fn to run from Stop, after every process is killed and
// before the logs are read. Closers run in reverse registration order, so a
// helper built on another closes first. Every helper that holds a listener, a
// goroutine, or a proxy in front of the processes registers one here instead
// of on the test, whose cleanups would run while the processes still live.
func (s *Stack) AddCloser(fn func()) {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	s.closers = append(s.closers, fn)
}

func (s *Stack) baseEnv() map[string]string {
	redisURL := fmt.Sprintf("redis://%s/%d", s.env.Redis.Addr, s.env.Redis.DB)
	// 16 random bytes in hex: the 32-character key the encryptors expect.
	encryptionKey := RandomHex(encryptionKeyBytes)
	return map[string]string{
		"DATABASE_URL":    s.appURL,
		"MIGRATION_MODE":  "validate",
		"REDIS_URL":       redisURL,
		"INTERNAL_SECRET": s.internalSecret,
		"JWT_SIGNING_KEY": RandomSecret(),
		// The idempotency middleware seals stored responses, so without a key
		// no trigger key ever completes.
		"ENCRYPTION_KEY":              encryptionKey,
		"SECRET_ENCRYPTION_KEY":       encryptionKey,
		"STRAIT_ENV":                  "development",
		"LOG_FORMAT":                  "json",
		"LOG_LEVEL":                   "info",
		"ALLOW_PRIVATE_ENDPOINTS":     trueValue,
		"GRPC_ENABLED":                "false",
		"OPS_BIND_ADDR":               "127.0.0.1",
		"RATE_LIMIT_REQUESTS":         "0",
		"TRIGGER_RATE_LIMIT_REQUESTS": "0",
		// Short timings so a killed process's runs are found quickly. The
		// config validator requires STALE_THRESHOLD >= 3 * HEARTBEAT_INTERVAL
		// and HEARTBEAT_INTERVAL < WORKER_DB_SYNC_INTERVAL < STALE_THRESHOLD.
		"HEARTBEAT_INTERVAL":      "1s",
		"WORKER_DB_SYNC_INTERVAL": "2s",
		"STALE_THRESHOLD":         "4s",
		"REAPER_INTERVAL":         "1s",
		"POLLER_INTERVAL":         "100ms",
		"WORKER_DRAIN_TIMEOUT":    "10s",
		"WORKER_CONCURRENCY":      "25",
		// The shared Postgres container allows 100 connections. Three
		// processes at the default 50 each, plus backends of killed processes
		// that Postgres has not reaped yet, exhaust it in a long kill loop.
		"DB_MAX_CONNS": "20",
		"DB_MIN_CONNS": "2",
	}
}

// close runs one step of Stop. A step panics when a goroutine of its helper did. That fails
// the test, and the steps after it still run, so no container or database stays behind.
func (s *Stack) close(what string, fn func()) {
	_, err := tick.Try(context.Background(), "close", func(context.Context) (tick.None, error) {
		fn()
		return tick.None{}, nil
	})
	if err != nil {
		s.tb.Errorf("stack: %s failed: %s", what, Describe(err))
	}
}

// createDatabase makes an empty database on the shared Postgres container so
// the binary applies its own migrations, as it does in production.
func (s *Stack) createDatabase(ctx context.Context) error {
	name := "strait_" + s.name + "_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := s.env.DB.Pool.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		return fmt.Errorf("create stack database: %w", err)
	}
	s.dbName = name
	u, err := url.Parse(s.env.DB.ConnStr)
	if err != nil {
		return fmt.Errorf("parse database url: %w", err)
	}
	u.Path = "/" + name
	s.dbURL = u.String()
	s.appURL, err = appURL(s.dbURL)
	return err
}

// OpenCheckerPool opens the harness's own pool and holds its connections
// open, so invariant checks still run when a kill loop has used up the
// server's connection slots.
func OpenCheckerPool(ctx context.Context, dbURL string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		return nil, fmt.Errorf("parse stack database url: %w", err)
	}
	cfg.MaxConns = 2
	cfg.MinConns = 2
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open stack database pool: %w", err)
	}
	if err := p.Ping(ctx); err != nil {
		p.Close()
		return nil, fmt.Errorf("ping stack database: %w", err)
	}
	return p, nil
}

// RandomHex returns n random bytes in hex.
func RandomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("stack: read random bytes: %v", err))
	}
	return hex.EncodeToString(b)
}

// RandomSecret returns a 64-character secret, above every length minimum the
// config validator sets.
func RandomSecret() string { return RandomHex(secretBytes) }

// The ports FreePort hands out end below the range Linux gives outgoing connections and mapped
// container ports (32768 to 60999). A port of that range can be taken between the pick and the
// process that binds it.
const (
	firstFreePort = 20000
	lastFreePort  = 32767
	freePortTries = 100
)

// handedOutPorts holds every port FreePort gave out. A port is free again until its process binds it,
// so without this two processes of one stack can get the same one.
var handedOutPorts sync.Map

// FreePort picks an unused loopback port that it has not given out before.
//
//nolint:contextcheck,nolintlint // binding a loopback port cannot block, so callers need no context
func FreePort() (int, error) {
	var listener net.ListenConfig
	var lastErr error
	for range freePortTries {
		//nolint:gosec // a test port needs no secure randomness
		port := firstFreePort + mathrand.IntN(lastFreePort-firstFreePort+1)
		l, err := listener.Listen(context.Background(), "tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			lastErr = err
			continue
		}
		if err := l.Close(); err != nil {
			return 0, fmt.Errorf("release port %d: %w", port, err)
		}
		if _, taken := handedOutPorts.LoadOrStore(port, struct{}{}); taken {
			lastErr = fmt.Errorf("port %d was given out before", port)
			continue
		}
		return port, nil
	}
	return 0, fmt.Errorf("pick a free port: %w", lastErr)
}

// MigrationsPath is the migrations directory of the module.
func MigrationsPath(tb testing.TB) string {
	tb.Helper()
	out, err := exec.CommandContext(context.Background(), "go", "list", "-m", "-f", "{{.Dir}}").Output()
	if err != nil {
		tb.Fatalf("stack: find module root: %v", err)
	}
	return filepath.Join(strings.TrimSpace(string(out)), "migrations")
}
