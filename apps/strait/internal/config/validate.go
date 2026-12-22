package config

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/samber/lo"

	"strait/internal/deadletter"
)

const (
	envBlobS3KMSKeyID     = "BLOB_S3_KMS_KEY_ID"
	envBlobS3Endpoint     = "BLOB_S3_ENDPOINT"
	envAuditRetentionDays = "AUDIT_RETENTION_DEFAULT_DAYS"
	schemeHTTP            = "http"
	schemeHTTPS           = "https"
	mustBeNonNegative     = "must be >= 0"
	mustBePositive        = "must be > 0"
	mustBePort            = "must be between 1 and 65535"
)

// Config invariants.
//
// The load previously accepted any value from env parsing and let downstream
// code handle garbage. A `Validate()` call at the end of Load catches
// whole classes of misconfiguration at startup instead of at runtime:
//
//   - A number or duration of zero or less where it has no meaning
//   - Cross-field relationships (poll interval < heartbeat interval)
//   - Counts with impossible bounds
//
// The validator is written as a list of independent checks so failures
// accumulate and surface in one batch, which is much less frustrating
// than fix-one-then-try-again loops on a cold start.

// MaxExecutorSlots is the most HTTP calls one executor may have going, and the most runs it may claim at once. With more,
// the one loop that claims is what limits a process, and another process does more.
const MaxExecutorSlots = 500

// maxWorkerCompletionWindow bounds what a finished run waits while it still holds its slot. It adds about
// its own length to each completion of a busy engine.
const maxWorkerCompletionWindow = 20 * time.Millisecond

// maxOutboxRelayBatchSize keeps a pass of the relay under half of what the audit
// SIEM drain buffers.
const maxOutboxRelayBatchSize = 2000

// Validate returns nil if the config is internally consistent and
// compatible with the queue reliability contract. On failure it returns
// an errors.Join wrapping every individual invariant violation.
//
//nolint:gocritic // a value receiver, as every Config method: a Config printed by value must still be redacted
func (c Config) Validate() error {
	return errors.Join(slices.Concat(
		connectionErrors(&c),
		numberErrors(&c),
		durationErrors(&c),
		timingErrors(&c),
		capacityErrors(&c),
		databaseBackpressureErrors(&c),
		enqueueBackpressureErrors(&c),
		choiceErrors(&c),
		policyErrors(&c),
	)...)
}

// MaxCronFireWorkers bounds CRON_FIRE_WORKERS. Each worker holds a connection
// while it fires.
const MaxCronFireWorkers = 32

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
	return append(errs, directConnectionErrors(c)...)
}

// poolerPorts are the ports connection poolers listen on by convention: 6432 is
// the PgBouncer default and 6543 the Supabase transaction pooler.
var poolerPorts = []string{"6432", "6543"}

// IsPoolerPort reports whether a connection pooler listens on port by convention.
func IsPoolerPort(port uint16) bool {
	return slices.Contains(poolerPorts, strconv.Itoa(int(port)))
}

// directConnectionErrors checks that only an api process goes through a
// transaction-mode pooler. Such a pooler keeps no session, and the leader locks,
// the sessions that listen for wakes and the startup settings of the other modes
// live in one: behind a pooler two processes could lead at once. A pooler shows by
// DB_PGBOUNCER_MODE or by its port; one on another port without the setting cannot
// be told from a server here.
func directConnectionErrors(c *Config) []error {
	var errs []error
	refuse := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	direct := c.Mode != ModeAPI
	if direct && c.DBPgBouncerMode {
		refuse("DB_PGBOUNCER_MODE is for api mode only: %s mode needs direct PostgreSQL connections for every pool, so unset it and point DATABASE_URL at the server", modeName(c))
	}
	if c.DBPgBouncerMode && !direct && c.DatabaseDirectURL == "" {
		refuse("DATABASE_DIRECT_URL is required when DB_PGBOUNCER_MODE is true: migrations and the sessions that listen for wakes cannot go through the pooler")
	}
	if port := poolerPort(c.DatabaseDirectURL); port != "" {
		refuse("DATABASE_DIRECT_URL is on connection pooler port %s: it must reach PostgreSQL directly", port)
	}

	for _, database := range []struct{ field, url string }{
		{field: databaseURLVar, url: c.DatabaseURL},
		{field: "DATABASE_PLATFORM_URL", url: c.DatabasePlatformURL},
		{field: "DATABASE_PURGE_URL", url: c.DatabasePurgeURL},
	} {
		port := poolerPort(database.url)
		switch {
		case port == "":
		case direct:
			refuse("%s is on connection pooler port %s: %s mode needs direct PostgreSQL connections for every pool; only api mode may use a pooler", database.field, port, modeName(c))
		case !c.DBPgBouncerMode:
			refuse("%s is on connection pooler port %s: set DB_PGBOUNCER_MODE to true, and DATABASE_DIRECT_URL to a direct connection", database.field, port)
		}
	}
	return errs
}

// modeName is the mode for a message: a Config built without one runs all of them.
func modeName(c *Config) string {
	if c.Mode == "" {
		return ModeAll
	}
	return c.Mode
}

// keywordPort matches the port of a keyword/value connection string.
var keywordPort = regexp.MustCompile(`(?:^|\s)port\s*=\s*'?([\d,]+)`)

// poolerPort returns the first port of databaseURL that belongs to a connection
// pooler, empty when none does.
func poolerPort(databaseURL string) string {
	port, _ := lo.Find(databasePorts(databaseURL), func(port string) bool { return slices.Contains(poolerPorts, port) })
	return port
}

// databasePorts reads the ports of databaseURL as the driver does: a port
// parameter replaces the ones in the host list, and each host of the list is tried.
// A string the driver cannot parse has none, and fails when the pool opens.
func databasePorts(databaseURL string) []string {
	u, err := url.Parse(databaseURL)
	if err != nil || !isPostgresURL(u) {
		matches := keywordPort.FindAllStringSubmatch(databaseURL, -1)
		if len(matches) == 0 {
			return nil
		}
		// The last one wins.
		return strings.Split(matches[len(matches)-1][1], ",")
	}
	if override := u.Query()["port"]; len(override) > 0 {
		return strings.Split(override[0], ",")
	}
	var ports []string
	for hostport := range strings.SplitSeq(u.Host, ",") {
		if _, port, err := net.SplitHostPort(hostport); err == nil {
			ports = append(ports, port)
		}
	}
	return ports
}

// minElsewhere is the min tag of a number that numberErrors leaves to a check of its own.
const minElsewhere = "none"

// numberErrors refuses each number and duration below the least value it takes: the one of its
// min tag, or anything above zero without the tag. Many of the readers of these settings replace
// a value they cannot use by a default of their own, so a bad one that got past the start would
// run as another value than the operator wrote.
func numberErrors(c *Config) []error {
	var errs []error
	config := reflect.ValueOf(c).Elem()
	for _, field := range configFields() {
		value := config.FieldByIndex(field.Index)
		number, ok := numberOf(value)
		least, tagged := field.Tag.Lookup("min")
		if !ok || least == minElsewhere {
			continue
		}
		name := field.Tag.Get("env")
		if !tagged {
			if math.IsNaN(number) || number <= 0 {
				errs = append(errs, fmt.Errorf("%s must be > 0, got %v", name, value))
			}
			continue
		}
		bound, err := strconv.ParseFloat(least, 64)
		if err != nil {
			errs = append(errs, fmt.Errorf("min tag of %s: %w", name, err))
			continue
		}
		if math.IsNaN(number) || number < bound {
			errs = append(errs, fmt.Errorf("%s must be >= %s, got %v", name, least, value))
		}
	}
	return errs
}

// numberOf reads a setting that is a number or a duration.
func numberOf(value reflect.Value) (float64, bool) {
	switch {
	case value.CanInt():
		return float64(value.Int()), true
	case value.CanFloat():
		return value.Float(), true
	default:
		return 0, false
	}
}

// durationErrors checks the durations that have an upper bound.
func durationErrors(c *Config) []error {
	var errs []error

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

	if c.CronFireWorkers < 0 || c.CronFireWorkers > MaxCronFireWorkers {
		errs = append(errs, fmt.Errorf("CRON_FIRE_WORKERS must be between 0 and %d, got %d", MaxCronFireWorkers, c.CronFireWorkers))
	}
	for _, size := range []struct {
		name  string
		value int
	}{
		{"ADAPTIVE_CONCURRENCY_MAX", c.AdaptiveConcurrencyMax},
		{"MAX_DEQUEUE_BATCH_SIZE", c.MaxDequeueBatchSize},
	} {
		if size.value > MaxExecutorSlots {
			errs = append(errs, fmt.Errorf("%s must be <= %d, got %d", size.name, MaxExecutorSlots, size.value))
		}
	}
	if c.OutboxRelayBatchSize < 1 || c.OutboxRelayBatchSize > maxOutboxRelayBatchSize {
		errs = append(errs, fmt.Errorf("OUTBOX_RELAY_BATCH_SIZE must be between 1 and %d, got %d", maxOutboxRelayBatchSize, c.OutboxRelayBatchSize))
	}
	errs = append(errs, validatePoolSizes(c)...)
	errs = append(errs, validateLockSessions(c)...)

	return errs
}

// databaseBackpressureErrors checks the settings that shed load on a busy pool.
func databaseBackpressureErrors(c *Config) []error {
	var errs []error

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

// enqueueBackpressureErrors checks the per-project enqueue token settings against each other.
func enqueueBackpressureErrors(c *Config) []error {
	if c.BackpressureEnabled && c.BackpressureDefaultMaxTokens == 0 {
		return []error{errors.New("BACKPRESSURE_DEFAULT_MAX_TOKENS must be > 0 when BACKPRESSURE_ENABLED=true")}
	}
	return nil
}

// choice is a setting that takes one of a list of values, spelled as the docs spell them.
type choice struct {
	name, value string
	allowed     []string
}

// choiceErrors refuses a value that is not on the list of its setting. What reads these settings
// falls back to the default on a value it does not know.
func choiceErrors(c *Config) []error {
	var errs []error
	for _, setting := range []choice{
		{name: "LOG_LEVEL", value: c.LogLevel, allowed: []string{"debug", "info", "warn", "error"}},
		{name: "LOG_FORMAT", value: c.LogFormat, allowed: []string{"json", "text"}},
		{name: "WF_STALL_ACTION", value: c.StalledPipelineAction, allowed: []string{"reconcile", "log_only", "fail_pipeline"}},
	} {
		if !slices.Contains(setting.allowed, setting.value) {
			errs = append(errs, fmt.Errorf("%s must be one of %s, got %q", setting.name, strings.Join(setting.allowed, ", "), setting.value))
		}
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
