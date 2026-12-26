package usage

import "strait/internal/domain"

// The limit and mode types live in domain, because config parses them and this module
// reads the store, which imports config. These are the names the module's callers use.
type (
	// LimitKey names one per-project limit in config.
	LimitKey = domain.UsageLimitKey
	// Limit is one configured value.
	Limit = domain.UsageLimit
	// LimitSet is the limits of one project, or the instance-wide default.
	LimitSet = domain.UsageLimitSet
	// Limits holds the instance default and every per-project set.
	Limits = domain.UsageLimits
	// Mode is how limits are enforced.
	Mode = domain.UsageMode
	// ConfigError says a usage limit value in config is invalid. Field names the key.
	ConfigError = domain.ConfigError
)

// Counted resources and value limits.
const (
	LimitJobs                   = domain.UsageLimitJobs
	LimitEnvironments           = domain.UsageLimitEnvironments
	LimitMembers                = domain.UsageLimitMembers
	LimitLogDrains              = domain.UsageLimitLogDrains
	LimitChannels               = domain.UsageLimitChannels
	LimitCronSchedules          = domain.UsageLimitCronSchedules
	LimitWorkers                = domain.UsageLimitWorkers
	LimitProjects               = domain.UsageLimitProjects
	LimitEventTriggers          = domain.UsageLimitEventTriggers
	LimitSubscriptionsPerSource = domain.UsageLimitSubscriptionsPerSource
	LimitStoredEvents           = domain.UsageLimitStoredEvents
	LimitConcurrency            = domain.UsageLimitConcurrency
	LimitRunRetentionDays       = domain.UsageLimitRunRetentionDays
	LimitRecordRetentionDays    = domain.UsageLimitRecordRetentionDays
	LimitRESTRequestsPerMinute  = domain.UsageLimitRESTRequestsPerMinute
	LimitMaxDispatchPriority    = domain.UsageLimitMaxDispatchPriority
	LimitPipelineSteps          = domain.UsageLimitPipelineSteps

	LimitWorkersPerKey           = domain.UsageLimitWorkersPerKey
	LimitWorkerMessagesPerSecond = domain.UsageLimitWorkerMessagesPerSecond
	LimitServeCallbacksPerSecond = domain.UsageLimitServeCallbacksPerSecond
)

// Enforcement modes.
const (
	ModeEnforce  = domain.UsageModeEnforce
	ModeWarn     = domain.UsageModeWarn
	ModeDisabled = domain.UsageModeDisabled
)

// NoLimits returns a Limits with nothing configured: only the built-in limits apply.
func NoLimits() *Limits { return domain.NoUsageLimits() }

// ParseLimits reads limits whose projects are named by their stored ids, as the tests of this repository have them. The
// server reads USAGE_LIMITS with domain.ParseUsageLimits, which takes the public id of a project and nothing else.
func ParseLimits(raw string) (*Limits, error) { return domain.ParseUsageLimitsByStoredID(raw) }

// ParseMode returns the mode named s. Empty means enforce.
func ParseMode(s string) (Mode, error) { return domain.ParseUsageMode(s) }

// ResourceKeys returns every counted resource key. The caller owns the slice.
func ResourceKeys() []LimitKey { return domain.UsageResourceKeys() }

// MeterLimitKey returns the key of the limit on meter m in period p.
func MeterLimitKey(m Meter, p Period) LimitKey { return domain.UsageMeterLimitKey(m, p) }
