package config

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"strait/internal/deadletter"
)

const (
	envBlobS3Endpoint       = "BLOB_S3_ENDPOINT"
	envAuditRetentionDays   = "AUDIT_RETENTION_DEFAULT_DAYS"
	envWorkerDBSyncInterval = "WORKER_DB_SYNC_INTERVAL"
	schemeHTTP              = "http"
	schemeHTTPS             = "https"
	mustBeNonNegative       = "must be >= 0"
	mustBePositive          = "must be > 0"
	mustBePort              = "must be between 1 and 65535"
)

// Config invariants.
//
// Load() previously accepted any value from env parsing and let downstream
// code handle garbage. A `Validate()` call at the end of Load catches
// whole classes of misconfiguration at startup instead of at runtime:
//
//   - Zero and negative durations where positive is required
//   - Cross-field relationships (poll interval < heartbeat interval)
//   - Counts with impossible bounds
//
// The validator is written as a list of independent checks so failures
// accumulate and surface in one batch, which is much less frustrating
// than fix-one-then-try-again loops on a cold start.

const maxWorkerCompletionWindow = 5 * time.Millisecond

// Validate returns nil if the config is internally consistent and
// compatible with the queue reliability contract. On failure it returns
// an errors.Join wrapping every individual invariant violation.
//
//nolint:gocritic // a value receiver, as every Config method: a Config printed by value must still be redacted
func (c Config) Validate() error {
	return errors.Join(slices.Concat(
		connectionErrors(&c),
		durationErrors(&c),
		timingErrors(&c),
		capacityErrors(&c),
		databaseBackpressureErrors(&c),
		enqueueBackpressureErrors(&c),
		policyErrors(&c),
	)...)
}

// MaxCronFireWorkers bounds CRON_FIRE_WORKERS. Each worker holds a connection
// while it fires.
const MaxCronFireWorkers = 32

// DBMinConnsForPoolSplit is the smallest DB_MAX_CONNS that is split into one
// pool per path. Below it one pool serves every path.
const DBMinConnsForPoolSplit = 16

func validatePoolSizes(c *Config) []error {
	var errs []error
	for _, size := range []struct {
		name  string
		conns int32
	}{
		{name: "DB_API_MAX_CONNS", conns: c.DBAPIMaxConns},
		{name: "DB_DISPATCH_MAX_CONNS", conns: c.DBDispatchMaxConns},
		{name: "DB_BACKGROUND_MAX_CONNS", conns: c.DBBackgroundMaxConns},
		{name: "DB_ANALYTICS_MAX_CONNS", conns: c.DBAnalyticsMaxConns},
		{name: "DB_LOCK_MAX_CONNS", conns: c.DBLockMaxConns},
	} {
		switch {
		case size.conns < 0:
			errs = append(errs, fmt.Errorf("%s must be >= 0, got %d", size.name, size.conns))
		case size.conns > 0 && c.DBMaxConns < DBMinConnsForPoolSplit:
			errs = append(errs, fmt.Errorf("%s needs DB_MAX_CONNS of at least %d, got %d",
				size.name, DBMinConnsForPoolSplit, c.DBMaxConns))
		}
	}
	return errs
}

// connectionErrors checks the addresses of the services the process connects to.
func connectionErrors(c *Config) []error {
	var errs []error

	if c.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	if c.RedisURL == "" && (c.RedisSentinelMaster == "" || len(c.RedisSentinelAddrs) == 0) {
		errs = append(errs, errors.New("REDIS_URL is required unless REDIS_SENTINEL_MASTER and REDIS_SENTINEL_ADDRS are configured"))
	}
	if c.RedisURL != "" {
		u, parseErr := url.Parse(c.RedisURL)
		if parseErr != nil || (u.Scheme != "redis" && u.Scheme != "rediss") {
			errs = append(errs, errors.New("REDIS_URL must be a valid redis:// or rediss:// URL"))
		}
	}
	if c.DBPgBouncerMode && c.DatabaseDirectURL == "" {
		errs = append(errs, errors.New("DATABASE_DIRECT_URL is required when DB_PGBOUNCER_MODE is true: the outbox relay and the timer leader need sessions that do not go through the pooler"))
	}

	return errs
}

// durationErrors checks each duration on its own.
func durationErrors(c *Config) []error {
	var errs []error

	// Positive-required durations.
	requirePositive := map[string]time.Duration{
		"HEARTBEAT_INTERVAL":               c.HeartbeatInterval,
		"REAPER_INTERVAL":                  c.ReaperInterval,
		"STALE_THRESHOLD":                  c.StaleThreshold,
		"POLLER_INTERVAL":                  c.PollerInterval,
		"REQUEST_TIMEOUT":                  c.RequestTimeout,
		"WORKER_DRAIN_TIMEOUT":             c.WorkerDrainTimeout,
		"DB_STATEMENT_TIMEOUT":             c.DBStatementTimeout,
		"DB_MAX_CONN_LIFETIME":             c.DBMaxConnLifetime,
		"DB_MAX_CONN_IDLE_TIME":            c.DBMaxConnIdleTime,
		"DB_HEALTH_CHECK_PERIOD":           c.DBHealthCheckPeriod,
		"DB_IDLE_IN_TRANSACTION_TIMEOUT":   c.DBIdleInTransactionTimeout,
		"DB_LOCK_TIMEOUT":                  c.DBLockTimeout,
		"DB_LONG_TXN_ALERT_THRESHOLD":      c.DBLongTxnAlertThreshold,
		"DB_WATCHDOG_INTERVAL":             c.DBWatchdogInterval,
		"DB_BACKPRESSURE_SAMPLE_INTERVAL":  c.DBBackpressureSampleInterval,
		envWorkerDBSyncInterval:            c.WorkerDBSyncInterval,
		"WORKER_HEARTBEAT_TIMEOUT":         c.WorkerHeartbeatTimeout,
		"WORKER_DISCONNECT_SWEEP_INTERVAL": c.WorkerDisconnectSweepInterval,
		"WORKER_DISCONNECT_ACK_TIMEOUT":    c.WorkerDisconnectAckTimeout,
		"GRPC_PUBSUB_STARTUP_TIMEOUT":      c.GRPCPubsubStartupTimeout,
	}
	for name, d := range requirePositive {
		if d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be > 0, got %v", name, d))
		}
	}

	// Sanity upper bounds. Durations that are absurdly large are almost
	// always a typo (24h1ms vs 24h, etc.).
	const maxReasonable = 7 * 24 * time.Hour
	reasonable := map[string]time.Duration{
		"HEARTBEAT_INTERVAL":   c.HeartbeatInterval,
		"POLLER_INTERVAL":      c.PollerInterval,
		"DB_STATEMENT_TIMEOUT": c.DBStatementTimeout,
		"DB_WATCHDOG_INTERVAL": c.DBWatchdogInterval,
	}
	for name, d := range reasonable {
		if d > maxReasonable {
			errs = append(errs, fmt.Errorf("%s %v exceeds reasonable max %v", name, d, maxReasonable))
		}
	}

	// The window is added to the time a finished run stays unwritten.
	if c.WorkerCompletionWindow < 0 || c.WorkerCompletionWindow > maxWorkerCompletionWindow {
		errs = append(errs, fmt.Errorf("WORKER_COMPLETION_WINDOW must be between 0 and %v, got %v", maxWorkerCompletionWindow, c.WorkerCompletionWindow))
	}

	return errs
}

// timingErrors checks the durations and counts that bound one another.
func timingErrors(c *Config) []error {
	var errs []error

	// Cross-field invariants.
	if c.PollerInterval >= c.HeartbeatInterval {
		errs = append(errs, fmt.Errorf("POLLER_INTERVAL (%v) must be < HEARTBEAT_INTERVAL (%v)", c.PollerInterval, c.HeartbeatInterval))
	}
	if c.StaleThreshold < c.HeartbeatInterval*3 {
		errs = append(errs, fmt.Errorf("STALE_THRESHOLD (%v) must be >= 3 * HEARTBEAT_INTERVAL (%v)", c.StaleThreshold, c.HeartbeatInterval*3))
	}
	if c.WorkerDBSyncInterval <= c.HeartbeatInterval {
		errs = append(errs, fmt.Errorf("WORKER_DB_SYNC_INTERVAL (%v) must be > HEARTBEAT_INTERVAL (%v)", c.WorkerDBSyncInterval, c.HeartbeatInterval))
	}
	if c.WorkerDBSyncInterval >= c.StaleThreshold {
		errs = append(errs, fmt.Errorf("WORKER_DB_SYNC_INTERVAL (%v) must be < STALE_THRESHOLD (%v)", c.WorkerDBSyncInterval, c.StaleThreshold))
	}
	if c.DBLockTimeout > c.DBStatementTimeout {
		errs = append(errs, fmt.Errorf("DB_LOCK_TIMEOUT (%v) must be <= DB_STATEMENT_TIMEOUT (%v)", c.DBLockTimeout, c.DBStatementTimeout))
	}
	if c.DBMinConns > c.DBMaxConns {
		errs = append(errs, fmt.Errorf("DB_MIN_CONNS (%d) must be <= DB_MAX_CONNS (%d)", c.DBMinConns, c.DBMaxConns))
	}

	return errs
}

// capacityErrors checks the worker, cron and pool counts.
func capacityErrors(c *Config) []error {
	var errs []error

	if c.WorkerConcurrency <= 0 {
		errs = append(errs, fmt.Errorf("WORKER_CONCURRENCY must be > 0, got %d", c.WorkerConcurrency))
	}
	if c.CronFireWorkers < 0 || c.CronFireWorkers > MaxCronFireWorkers {
		errs = append(errs, fmt.Errorf("CRON_FIRE_WORKERS must be between 0 and %d, got %d", MaxCronFireWorkers, c.CronFireWorkers))
	}
	if c.DBMaxConns < 1 {
		errs = append(errs, fmt.Errorf("DB_MAX_CONNS must be >= 1, got %d", c.DBMaxConns))
	}
	errs = append(errs, validatePoolSizes(c)...)

	return errs
}

// databaseBackpressureErrors checks the settings that shed load on a busy pool.
func databaseBackpressureErrors(c *Config) []error {
	var errs []error

	if c.DBBackpressureAcquireWaitThreshold < 0 {
		errs = append(errs, fmt.Errorf("DB_BACKPRESSURE_ACQUIRE_WAIT_THRESHOLD must be >= 0, got %v", c.DBBackpressureAcquireWaitThreshold))
	}
	if c.DBBackpressureReadOccupancyThreshold <= 0 || c.DBBackpressureReadOccupancyThreshold > 1 {
		errs = append(errs, fmt.Errorf("DB_BACKPRESSURE_READ_OCCUPANCY_THRESHOLD must be > 0 and <= 1, got %v", c.DBBackpressureReadOccupancyThreshold))
	}
	if c.DBBackpressureMaxWait < 0 || c.DBBackpressureMaxWait > 2*time.Second {
		errs = append(errs, fmt.Errorf("DB_BACKPRESSURE_MAX_WAIT must be between 0 and 2s, got %v", c.DBBackpressureMaxWait))
	}
	if c.DBBackpressureOccupancyThreshold <= 0 || c.DBBackpressureOccupancyThreshold > 1 {
		errs = append(errs, fmt.Errorf("DB_BACKPRESSURE_OCCUPANCY_THRESHOLD must be > 0 and <= 1, got %v", c.DBBackpressureOccupancyThreshold))
	}

	return errs
}

// enqueueBackpressureErrors checks the per-project enqueue token settings.
func enqueueBackpressureErrors(c *Config) []error {
	var errs []error

	if c.BackpressureDefaultMaxTokens < 0 {
		errs = append(errs, fmt.Errorf("BACKPRESSURE_DEFAULT_MAX_TOKENS must be >= 0, got %d", c.BackpressureDefaultMaxTokens))
	}
	if c.BackpressureDefaultRefillPerSec < 0 {
		errs = append(errs, fmt.Errorf("BACKPRESSURE_DEFAULT_REFILL_PER_SEC must be >= 0, got %d", c.BackpressureDefaultRefillPerSec))
	}
	if c.BackpressureLocalLeaseSize < 1 {
		errs = append(errs, fmt.Errorf("BACKPRESSURE_LOCAL_LEASE_SIZE must be >= 1, got %d", c.BackpressureLocalLeaseSize))
	}
	if c.BackpressureEnabled && c.BackpressureDefaultMaxTokens == 0 {
		errs = append(errs, errors.New("BACKPRESSURE_DEFAULT_MAX_TOKENS must be > 0 when BACKPRESSURE_ENABLED=true"))
	}

	return errs
}

// policyErrors checks the trace mode and the dead letter policy.
func policyErrors(c *Config) []error {
	var errs []error

	switch strings.ToLower(strings.TrimSpace(c.ExecutionTraceMode)) {
	case "off", "errors", "full":
	default:
		errs = append(errs, fmt.Errorf("EXECUTION_TRACE_MODE must be off, errors, or full, got %q", c.ExecutionTraceMode))
	}

	// DLQ invariants.
	if c.DLQMaxPerJob > 0 && c.DLQMaxPerProject > 0 && c.DLQMaxPerJob > c.DLQMaxPerProject {
		errs = append(errs, fmt.Errorf("DLQ_MAX_PER_JOB (%d) must be <= DLQ_MAX_PER_PROJECT (%d)", c.DLQMaxPerJob, c.DLQMaxPerProject))
	}
	if policy := deadletter.Policy(c.DLQOverflowPolicy); policy != "" &&
		policy != deadletter.DropOldest && policy != deadletter.Reject {
		errs = append(errs, fmt.Errorf("DLQ_OVERFLOW_POLICY must be drop_oldest or reject, got %q", c.DLQOverflowPolicy))
	}

	return errs
}
