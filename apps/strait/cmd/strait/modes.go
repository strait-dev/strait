package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"

	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"
	"github.com/sourcegraph/conc/pool"

	"strait/internal/api"
	straitcache "strait/internal/cache"
	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/health"
	"strait/internal/httputil"
	"strait/internal/pubsub"
	"strait/internal/queue"
	"strait/internal/telemetry"
	"strait/internal/usage"
	"strait/internal/workers"
	"strait/internal/workflow"
)

// process is what the components of one server process start from.
type process struct {
	group *pool.ContextPool
	cfg   *config.Config

	pools         *databasePools
	paths         dataPaths
	publisher     pubsub.Publisher
	redis         *redis.Client
	backpressure  *queue.Backpressure
	cacheRegistry *straitcache.Registry
	cacheBus      *straitcache.Bus
	// dependents is the job dependents cache every path of the process shares.
	dependents    *workflow.StepCallback
	usage         *usageRuntime
	encryptor     api.Encryptor
	logDrainAllow *httputil.PrivateAllowlist
	// analytics is nil when there is no ClickHouse to export to.
	analytics *clickhouse.Exporter

	metrics        *telemetry.Metrics
	metricsHandler http.Handler
	health         *health.Registry

	httpAPI apiServerDeps
	runtime workerRuntimeDeps

	// delivery is what the gRPC server of a gateway is told, empty in a process that dispatches to its
	// workers itself.
	delivery []workers.ServerOption

	ops *opsServer
	// stops end what must outlive every service, the last one started first.
	stops []func()
}

// component is one part of the server and the modes that run it. The table below
// is the only place a mode decides what a process starts.
type component struct {
	name  string
	modes []string
	// inAll names the component that does this one's work in a process that runs
	// everything, for a component that all mode leaves out.
	inAll string
	start func(p *process) error
}

var (
	everyMode   = config.Modes()
	engineModes = []string{config.ModeEngine, config.ModeAll}
)

// Component names that another part of the table refers to.
const (
	componentHTTPAPI  = "http api"
	componentExecutor = "executor"
)

// components lists every part of the server in start order: what a service waits
// on comes before it. An api or gateway process runs no scheduler, no outbox
// relay, no delivery worker, no executor and no loop that has one owner
// (ADR 0003).
//
//nolint:gochecknoglobals // a constant table
var components = []component{
	{
		name: "ops listener", modes: []string{config.ModeEngine, config.ModeGateway}, inAll: componentHTTPAPI,
		start: startOps,
	},
	{
		// The api mode records job metadata and the engine run analytics.
		name: "analytics export", modes: []string{config.ModeAPI, config.ModeEngine, config.ModeAll},
		start: func(p *process) error {
			startAnalyticsExport(p)
			return nil
		},
	},
	{
		name: "pool tuners", modes: everyMode,
		start: func(p *process) error {
			tuners, err := newPoolTuners(p.pools)
			if err != nil {
				return err
			}
			for _, tuner := range tuners {
				p.group.Go(tuner.Run)
			}
			return nil
		},
	},
	{
		name: "cache bus", modes: everyMode,
		start: func(p *process) error {
			startCacheBus(p.group, p.cacheRegistry, p.cacheBus)
			return nil
		},
	},
	{
		name: "queue ticker", modes: engineModes,
		start: func(p *process) error {
			startQueueTicker(p.group, p.paths.dispatch.queue, p.paths.background.queries)
			return nil
		},
	},
	{
		// A node refills the leases of its own enqueues.
		name: "backpressure refills", modes: everyMode,
		start: func(p *process) error {
			p.group.Go(p.backpressure.RunRefills)
			return nil
		},
	},
	{
		name: "usage reconcile", modes: engineModes,
		start: func(p *process) error {
			startUsageReconcile(p.group, p.usage)
			return nil
		},
	},
	{
		// Every mode enqueues runs, so every mode leases.
		name: "usage leases", modes: everyMode,
		start: func(p *process) error {
			startUsageLeases(p.group, p.usage)
			return nil
		},
	},
	{
		// Every mode ends runs, and a stale cache would leave a dependent waiting.
		name: "job dependents listener", modes: everyMode,
		start: func(p *process) error {
			startJobDependentsListener(p.group, p.cfg, p.dependents)
			return nil
		},
	},
	{
		name: "webhook delivery", modes: engineModes,
		start: func(p *process) error {
			startWebhookWorker(p.group, p.cfg, newEventNotifier(p))
			return nil
		},
	},
	{
		name: "notification delivery", modes: engineModes,
		start: func(p *process) error {
			startNotificationWorker(p.group, p.cfg, p.paths.background.queries, p.metrics)
			return nil
		},
	},
	{
		name: "budget release", modes: engineModes,
		start: func(p *process) error {
			queries := p.paths.background.queries
			startBudgetRelease(p.group, usage.NewBudgets(usage.NewPGBudgetStore(queries), slog.Default()).WithEstimator(queries))
			return nil
		},
	},
	{
		name: "run cost sweep", modes: engineModes,
		start: func(p *process) error {
			startRunCostSweep(p.group, usage.NewRunCostRecorder(usage.NewCostPGStore(p.pools.background), nil, slog.Default()))
			return nil
		},
	},
	{
		name: "log drain delivery", modes: engineModes,
		start: func(p *process) error {
			startLogDrainWorker(p.group, p.cfg, p.logDrainAllow, p.paths.background.queries, p.metrics)
			return nil
		},
	},
	{
		name: "database watchdog", modes: engineModes,
		start: func(p *process) error {
			startDBWatchdog(p.group, p.cfg, p.pools.background)
			return nil
		},
	},
	{
		name: "queue health sampler", modes: engineModes,
		start: func(p *process) error {
			startQueueHealthSampler(p.group, p.pools.backgroundDB)
			return nil
		},
	},
	{
		name: "database pool samplers", modes: everyMode,
		start: func(p *process) error {
			startDBPoolSamplers(p.group, p.pools)
			return nil
		},
	},
	{
		// In all mode the executor of the process sends its runs to the streams itself.
		name: "task delivery", modes: []string{config.ModeGateway}, inAll: componentExecutor,
		start: func(p *process) error {
			startTaskDelivery(p)
			return nil
		},
	},
	{
		name: "grpc server", modes: []string{config.ModeGateway, config.ModeAll},
		start: startWorkerPlane,
	},
	{
		name: componentHTTPAPI, modes: []string{config.ModeAPI, config.ModeAll},
		start: func(p *process) error {
			startAPIServer(p.httpAPI)
			return nil
		},
	},
	{
		name: "outbox relay", modes: engineModes,
		start: func(p *process) error {
			startOutboxRelay(p.runtime)
			return nil
		},
	},
	{
		name: componentExecutor, modes: engineModes,
		start: func(p *process) error {
			observeExecutor(p.runtime, startExecutor(p.runtime))
			return nil
		},
	},
	{
		name: "scheduler", modes: engineModes,
		start: func(p *process) error {
			startScheduler(p.runtime)
			return nil
		},
	},
	{
		// It opens no listener unless profiling is on.
		name: "profiling listener", modes: everyMode,
		start: func(p *process) error {
			startProfilingServer(p.group, p.cfg, p.redis, p.metrics, version)
			return nil
		},
	},
}

// componentsOf returns the components a process in mode runs, in start order.
func componentsOf(mode string) []component {
	var running []component
	for _, c := range components {
		if slices.Contains(c.modes, mode) {
			running = append(running, c)
		}
	}
	return running
}

// serve starts run and returns once every component has stopped. They stop when
// ctx ends, when one of them fails, or when one cannot start. It returns no error
// for a stop that ctx asked for and that nothing failed in.
func (p *process) serve(signal context.Context, run []component) error {
	ctx, cancel := context.WithCancel(signal)
	defer cancel()
	// Every error is kept, so a component that ends with its context cannot hide one that fails later.
	p.group = pool.New().WithContext(ctx).WithCancelOnError()
	p.httpAPI.group, p.runtime.group = p.group, p.group
	defer p.stop()

	for _, c := range run {
		if err := c.start(p); err != nil {
			cancel()
			// What already runs drains as it does at a shutdown.
			if stopErr := failuresOf(p.group.Wait(), true); stopErr != nil {
				slog.Error("a service failed while the process stopped", "error", stopErr)
			}
			return fmt.Errorf("start %s: %w", c.name, err)
		}
	}
	if p.ops != nil {
		p.ops.handler.SetReady()
	}
	if err := failuresOf(p.group.Wait(), signal.Err() != nil); err != nil {
		return fmt.Errorf("services: %w", err)
	}
	return nil
}

// failuresOf leaves out of what the components returned the ones that only say that their context
// ended. Those mean nothing when the process was told to stop, or when another component failed and
// stopped them. With neither, a component has ended that should be running, and that is a failure.
func failuresOf(err error, stopped bool) error {
	if err == nil {
		return nil
	}
	errs := []error{err}
	if joined, ok := err.(interface{ Unwrap() []error }); ok { //nolint:errorlint // the pool joins them itself
		errs = joined.Unwrap()
	}
	failed := lo.Reject(errs, func(err error, _ int) bool { return onlyCanceled(err) })
	if len(failed) == 0 && !stopped {
		return err
	}
	return errors.Join(failed...)
}

// onlyCanceled reports whether err says nothing but that a context was canceled. One that also wraps
// another error does not.
func onlyCanceled(err error) bool {
	switch e := err.(type) { //nolint:errorlint // it walks the tree itself
	case interface{ Unwrap() []error }:
		return lo.EveryBy(e.Unwrap(), onlyCanceled)
	case interface{ Unwrap() error }:
		return onlyCanceled(e.Unwrap())
	default:
		return errors.Is(err, context.Canceled)
	}
}

// onStop registers what runs once every service has stopped.
func (p *process) onStop(stop func()) { p.stops = append(p.stops, stop) }

func (p *process) stop() {
	for _, stop := range slices.Backward(p.stops) {
		stop()
	}
}

// startAnalyticsExport starts the exporter on a context the shutdown signal does
// not end: runs that finish during the drain still enqueue records, and the stop
// that follows every service sends them.
func startAnalyticsExport(p *process) {
	if p.analytics == nil {
		return
	}
	startExporter(context.Background(), p.analytics)
	p.onStop(p.analytics.Stop)
	slog.Info("clickhouse exporter enabled",
		"batch_size", p.cfg.ClickHouseBatchSize,
		"flush_interval", p.cfg.ClickHouseFlushInterval,
	)
}

// startWorkerPlane starts the gRPC server of customer workers and hands it to the
// executor of the same process.
func startWorkerPlane(p *process) error {
	dispatch := p.paths.dispatch
	limits := usage.NewGatewayLimits(p.usage.svc, dispatch.queries)
	plane, err := startGRPCServer(p.group, p.cfg, dispatch.queries, p.publisher, p.redis, dispatch.queue, version, p.encryptor, //nolint:contextcheck // each stream carries its own context to the interceptors
		append(p.delivery, workers.WithConnectionLimit(usage.NewConnectionLimiter(limits, p.redis)))...)
	if err != nil {
		return err
	}
	if plane != nil {
		startGatewayLimits(p.group, limits)
	}
	p.runtime.workerPlane = plane
	return nil
}
