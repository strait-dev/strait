// Package workers provides the gRPC server for the Worker mode streaming API.
package workers

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// Message size caps on the worker stream. The receive cap keeps a hostile worker
// from sending a huge message; a message over it closes the stream with
// ResourceExhausted.
const (
	maxWorkerRecvMsgBytes = protocol.MaxWorkerMessageBytes // 1 MiB
	maxWorkerSendMsgBytes = protocol.MaxServerMessageBytes // 4 MiB
)

// Server wraps the gRPC server and all its dependencies.
type Server struct {
	cfg             *config.Config
	queries         *store.Queries
	pub             pubsub.Publisher
	registry        *ConnectionRegistry
	resultChannels  *ResultChannelRegistry
	runFinalizer    atomic.Value
	authLimiter     grpcAuthLimiter
	apiKeyResolver  apiKeyResolver
	secretDecryptor SecretDecryptor
	connectionLimit ConnectionLimit
	readyRunQueue   ReadyRunEnqueuer
	liveness        *workerLiveness
	logs            *logPublisher
	audit           *auditGroup
	gs              *grpc.Server
	version         string
	delivery        *delivery
	notifyEngine    func(channel string)
	// background replaces the database sync and sweep loops that Serve runs;
	// tests use it to hold a loop open.
	background []func(context.Context)
}

// ConnectionLimit is the worker connection limit seam: how many streams a project
// and an API key may have open, and how fast each may send. A nil ConnectionLimit
// admits every worker.
//
// ReserveConnection is called once a stream has authenticated, before its first
// message. The server calls the returned Release when the stream ends. An error
// that says it is over a limit (OverLimit) refuses the stream as over its quota,
// and any other as unavailable. RenewConnections extends the leases of many
// reservations in one call and returns one error per reservation, in order; the
// server calls it for reservations that have used a third of their lease, and
// closes the stream of one only once its renewals have failed for as long as a
// lease lasts. Existing connections are never evicted: this is a connect-time
// gate.
type ConnectionLimit interface {
	ReserveConnection(ctx context.Context, ref domain.WorkerConnectionRef, lease time.Duration) (domain.WorkerConnection, error)
	RenewConnections(ctx context.Context, refs []domain.WorkerConnectionRef, lease time.Duration) []error
}

// ReadyRunEnqueuer is implemented by queue backends that can emit a ready
// event for an existing run after store-owned recovery moves it back to queued.
type ReadyRunEnqueuer interface {
	EnqueueExisting(ctx context.Context, run *domain.JobRun) error
}

type ServerOption func(*Server)

func WithAuthLimiter(limiter grpcAuthLimiter) ServerOption {
	return func(s *Server) {
		s.authLimiter = limiter
	}
}

func WithAPIKeyCache(client redis.Cmdable, ttl time.Duration) ServerOption {
	return func(s *Server) {
		s.apiKeyResolver = newCachedAPIKeyResolver(client, ttl, queryAPIKeyResolver(s.queries))
	}
}

func WithVersion(version string) ServerOption {
	return func(s *Server) {
		s.version = version
	}
}

func WithSecretDecryptor(dec SecretDecryptor) ServerOption {
	return func(s *Server) {
		s.secretDecryptor = dec
	}
}

// WithConnectionLimit attaches the limits of worker streams.
func WithConnectionLimit(limit ConnectionLimit) ServerOption {
	return func(s *Server) {
		s.connectionLimit = limit
	}
}

func WithReadyRunEnqueuer(enqueuer ReadyRunEnqueuer) ServerOption {
	return func(s *Server) {
		s.readyRunQueue = enqueuer
	}
}

// WithGateway lets engines of other processes send runs to the workers of this server, instead of an
// executor of this process. id names the server in every row it claims and is new in every process
// (NewGatewayID). woken gets a token whenever GatewayChannel(id) is notified, and notify sends a
// notification.
func WithGateway(id string, woken <-chan struct{}, notify func(channel string)) ServerOption {
	return func(s *Server) {
		s.notifyEngine = notify
		s.delivery = &delivery{
			gatewayID: id, store: s.queries, registry: s.registry, woken: woken, notify: notify,
			poll: deliveryPollInterval, told: map[string]struct{}{},
		}
	}
}

// NewServer creates a new gRPC Server. It does not start listening.
//
// Preconditions:
//   - pub MUST be non-nil. The worker stream depends on the publisher for
//     cross-replica force-disconnect, API-key revocation broadcast, and
//     run-result / log-line fan-out. A nil publisher would panic the first
//     time a worker connects (Subscribe / Publish dereference). We refuse
//     to boot rather than serve a half-functional stream.
//   - cfg.JWTSigningKey MUST be set. Every stream gets a connection token signed
//     with it, and a stream with no token would not end with a lost revocation.
//   - Returns an error if TLS is configured but cert/key cannot be loaded;
//     silent fallback to plaintext would leak API keys in transit.
func NewServer(cfg *config.Config, queries *store.Queries, pub pubsub.Publisher, opts ...ServerOption) (*Server, error) {
	if pub == nil {
		return nil, errors.New("grpc server: pubsub publisher is required (set REDIS_URL or disable GRPC_ENABLED)")
	}
	if cfg.JWTSigningKey == "" {
		return nil, errors.New("grpc server: JWT_SIGNING_KEY is required to issue connection tokens")
	}
	s := &Server{
		cfg:            cfg,
		queries:        queries,
		pub:            pub,
		registry:       NewConnectionRegistry(),
		resultChannels: NewResultChannelRegistry(),
		apiKeyResolver: queryAPIKeyResolver(queries),
		version:        wordUnknown,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.authLimiter == nil {
		// No brute-force protection on the gRPC worker-auth path. The production
		// wiring always passes WithAuthLimiter; warn loudly so a manual/community
		// deployment that omits it does not silently run without throttling.
		slog.Warn("grpc server: no auth limiter configured; gRPC worker authentication is NOT rate limited")
	}
	if s.connectionLimit == nil {
		slog.Warn("grpc server: no connection limit configured; the number of worker streams is NOT limited")
	}
	if s.delivery != nil {
		s.delivery.signer = assignmentSigner{jwtSigningKey: s.tokenSigningKey(), decryptor: s.secretDecryptor}
	}
	svc := s.newWorkerService()
	s.liveness = newWorkerLiveness(s.registry, s.queries, s.connectionLimit, svc.workerConnectionLease(), s.dbSyncInterval())
	s.liveness.gatewayID = svc.gatewayID()
	svc.liveness = s.liveness
	s.logs = newLogPublisher(s.pub, logPublishQueue)
	svc.logs = s.logs
	s.audit = newAuditGroup(s.queries)
	svc.audit = s.audit
	gs, err := s.buildServer(svc)
	if err != nil {
		return nil, err
	}
	s.gs = gs
	return s, nil
}

// Registry returns the connection registry for external use (e.g. dispatcher).
func (s *Server) Registry() *ConnectionRegistry {
	return s.registry
}

// WorkerDispatcher returns a WorkerDispatcher wired to this server's registry
// and result channel registry. Used by the executor to dispatch worker-mode runs.
func (s *Server) WorkerDispatcher(jwtSigningKey string) *WorkerDispatcher {
	dispatcher := NewWorkerDispatcher(s.registry, s.queries, jwtSigningKey, s.resultChannels).
		WithSecretDecryptor(s.secretDecryptor)
	dispatcher.readyRunQueue = s.readyRunQueue
	return dispatcher
}

// SetRunResultFinalizer wires the executor-owned completion path for worker
// results that arrive after the normal dispatch goroutine is gone.
func (s *Server) SetRunResultFinalizer(finalizer WorkerRunResultFinalizer) {
	if finalizer != nil {
		s.runFinalizer.Store(finalizer)
	}
}

// Serve starts the gRPC listener and blocks until ctx is cancelled or an error occurs.
// It also starts the liveness flush, log publisher, and sweep background loops.
func (s *Server) Serve(ctx context.Context) error {
	if !s.cfg.GRPCEnabled {
		slog.Info("grpc server disabled via GRPC_ENABLED=false")
		<-ctx.Done()
		return nil
	}

	if err := validateGRPCPlaintextExposure(s.cfg); err != nil {
		return err
	}

	addr := grpcListenAddress(s.cfg)
	// The listener must open even when ctx is already over: Serve then stops
	// it through GracefulStop.
	ln, err := (&net.ListenConfig{}).Listen(context.WithoutCancel(ctx), "tcp", addr)
	if err != nil {
		return fmt.Errorf("grpc listen %s: %w", addr, err)
	}
	slog.Info("grpc server listening", "addr", addr)

	defer s.startStreamWork(ctx)()

	// Serve returns only after everything it started has ended, so the caller can
	// close the database and Redis behind it. The context is ended on every
	// return, which also ends the loops and the stop watcher when Serve fails on
	// its own.
	ctx, cancel := context.WithCancel(ctx)
	var bgWG, shutdownWG conc.WaitGroup
	defer bgWG.Wait()
	defer shutdownWG.Wait()
	defer cancel()

	for _, loop := range s.backgroundLoops() {
		bgWG.Go(func() { loop(ctx) })
	}

	shutdownWG.Go(func() { s.stopWhenDone(ctx) })

	// A context cancelled right after start can reach GracefulStop before
	// Serve runs; Serve then returns ErrServerStopped, which is a clean stop.
	if err := s.gs.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("grpc serve: %w", err)
	}
	return nil
}

// grpcGracefulStopTimeout is how long open streams get to end before the server
// closes them.
const grpcGracefulStopTimeout = 30 * time.Second

// GracefulStop stops the gRPC server gracefully.
func (s *Server) GracefulStop() {
	s.gs.GracefulStop()
}

func (s *Server) dbSyncInterval() time.Duration {
	if s.cfg == nil {
		return 0
	}
	return s.cfg.WorkerDBSyncInterval
}

func (s *Server) tokenSigningKey() string {
	if s.cfg == nil {
		return ""
	}
	return s.cfg.JWTSigningKey
}

func (s *Server) newWorkerService() *workerService {
	return &workerService{
		queries:         s.queries,
		pub:             s.pub,
		registry:        s.registry,
		cfg:             s.cfg,
		resultChannels:  s.resultChannels,
		runFinalizer:    &s.runFinalizer,
		authLimiter:     s.authLimiter,
		apiKeyResolver:  s.apiKeyResolver,
		tokenSigningKey: s.tokenSigningKey(),
		connectionLimit: s.connectionLimit,
		readyRunQueue:   s.readyRunQueue,
		resultWrites:    make(chan struct{}, maxExtraResultWrites),
		delivery:        s.delivery,
		notifyEngine:    s.notifyEngine,
	}
}

func (s *Server) buildServer(svc *workerService) (*grpc.Server, error) {
	kpParams := keepalive.ServerParameters{
		Time:    s.cfg.GRPCKeepaliveTime,
		Timeout: s.cfg.GRPCKeepaliveTimeout,
	}
	kpPolicy := keepalive.EnforcementPolicy{
		MinTime:             10 * time.Second,
		PermitWithoutStream: true,
	}

	opts := []grpc.ServerOption{
		grpc.KeepaliveParams(kpParams),
		grpc.KeepaliveEnforcementPolicy(kpPolicy),
		grpc.MaxRecvMsgSize(maxWorkerRecvMsgBytes),
		grpc.MaxSendMsgSize(maxWorkerSendMsgBytes),
		grpc.ChainUnaryInterceptor(unaryInterceptorChainWithMetadata(s.sentryMetadata())...),
		grpc.ChainStreamInterceptor(streamInterceptorChainWithMetadata(s.sentryMetadata())...),
	}

	// TLS is mutually exclusive: either both paths are set and both must load,
	// or both are empty and Serve enforces the plaintext exposure policy.
	// Partial config or load failure is a hard error so an operator who
	// configured TLS never silently runs cleartext.
	certPath := s.cfg.GRPCTLSCertPath
	keyPath := s.cfg.GRPCTLSKeyPath
	if certPath != "" {
		if keyPath == "" {
			return nil, errors.New("grpc tls: both GRPC_TLS_CERT_PATH and GRPC_TLS_KEY_PATH must be set together")
		}
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			return nil, fmt.Errorf("grpc tls: load cert %s: %w", certPath, err)
		}
		tlsCfg := &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		}
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsCfg)))
		slog.Info("grpc TLS enabled", "cert", certPath)
	} else if keyPath != "" {
		return nil, errors.New("grpc tls: both GRPC_TLS_CERT_PATH and GRPC_TLS_KEY_PATH must be set together")
	}

	gs := grpc.NewServer(opts...)

	// Register worker service.
	workerv1.RegisterWorkerServiceServer(gs, svc)

	// Register standard health service.
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	hs.SetServingStatus("strait.worker.v1.WorkerService", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(gs, hs)

	return gs, nil
}

func (s *Server) sentryMetadata() grpcSentryMetadata {
	meta := grpcSentryMetadata{
		version: s.version,
	}
	if s.cfg != nil {
		meta.mode = s.cfg.Mode
		meta.region = s.cfg.DefaultRegion
	}
	return meta
}

func grpcListenAddress(cfg *config.Config) string {
	host := grpcBindAddr(cfg)
	return net.JoinHostPort(host, strconv.Itoa(cfg.GRPCPort))
}

func grpcBindAddr(cfg *config.Config) string {
	if cfg == nil || cfg.GRPCBindAddr == "" {
		return "127.0.0.1"
	}
	return cfg.GRPCBindAddr
}

func validateGRPCPlaintextExposure(cfg *config.Config) error {
	if cfg == nil {
		return errors.New("grpc config is required")
	}
	if cfg.GRPCTLSCertPath != "" && cfg.GRPCTLSKeyPath != "" {
		return nil
	}
	if cfg.GRPCAllowPlaintext {
		return nil
	}
	if isLoopbackBindAddr(grpcBindAddr(cfg)) {
		return nil
	}
	return fmt.Errorf("grpc plaintext listener refused on non-loopback bind address %q; configure GRPC_TLS_CERT_PATH/GRPC_TLS_KEY_PATH or set GRPC_ALLOW_PLAINTEXT=true", grpcBindAddr(cfg))
}

func isLoopbackBindAddr(addr string) bool {
	host := strings.Trim(strings.TrimSpace(addr), "[]")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// startStreamWork runs what open streams depend on and returns what stops it.
func (s *Server) startStreamWork(ctx context.Context) (stop func()) {
	// Streams stay open while the server stops gracefully, so the stream work
	// (liveness flush, log publishing, the group commit of audit events and the delivery of tasks and
	// cancels) runs on a context detached from ctx and stops only after everything below has ended
	// (the caller defers this first, so it runs last); until then leases are renewed, log lines
	// published and workers told to stop what was canceled.
	streamCtx, stopStreamWork := context.WithCancel(context.WithoutCancel(ctx))
	streamWG := &conc.WaitGroup{}
	streamWG.Go(func() { s.liveness.run(streamCtx) })
	streamWG.Go(func() { s.logs.run(streamCtx) })
	streamWG.Go(func() { s.audit.run(streamCtx) })
	if s.delivery != nil {
		streamWG.Go(func() { s.delivery.run(streamCtx) })
	}
	return func() {
		stopStreamWork()
		streamWG.Wait()
	}
}

func (s *Server) backgroundLoops() []func(context.Context) {
	if s.background != nil {
		return s.background
	}
	return []func(context.Context){
		func(ctx context.Context) {
			runSweep(ctx, s.registry, s.queries, s.cfg.WorkerHeartbeatTimeout, s.cfg.WorkerDisconnectSweepInterval, s.readyRunQueue)
		},
	}
}

// stopWhenDone stops the server once ctx ends, by force when open streams do not
// end in time.
func (s *Server) stopWhenDone(ctx context.Context) {
	<-ctx.Done()
	slog.Info("grpc server shutting down")
	if s.delivery != nil {
		// The next liveness flush tells engines, which then send these workers nothing new.
		s.registry.drainAll()
	}
	var stopWG conc.WaitGroup
	stopped := make(chan struct{})
	stopWG.Go(func() {
		s.gs.GracefulStop()
		close(stopped)
	})
	timer := time.NewTimer(grpcGracefulStopTimeout)
	defer timer.Stop()
	select {
	case <-stopped:
		slog.Info("grpc server stopped gracefully")
	case <-timer.C:
		slog.Warn("grpc graceful stop timed out; forcing stop")
		s.gs.Stop()
	}
	stopWG.Wait()
}
