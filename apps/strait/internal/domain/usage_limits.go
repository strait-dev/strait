package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strconv"

	"github.com/google/uuid"
)

// UsageLimitKey names one per-project limit in config.
type UsageLimitKey string

// Counted resources. They have no period (USE-Q16): the limit is the most rows a project
// may hold at once, except where a key names a narrower owner.
const (
	UsageLimitJobs          UsageLimitKey = "jobs"
	UsageLimitEnvironments  UsageLimitKey = "environments"
	UsageLimitMembers       UsageLimitKey = "members"
	UsageLimitLogDrains     UsageLimitKey = "log_drains"
	UsageLimitChannels      UsageLimitKey = "channels"
	UsageLimitCronSchedules UsageLimitKey = "cron_schedules"
	UsageLimitWorkers       UsageLimitKey = "workers"
	// UsageLimitEventTriggers counts the event waits the job runs of a project hold open, not the
	// rows of waits that ended. Waits of pipeline steps are left out: no caller can be refused.
	UsageLimitEventTriggers UsageLimitKey = "event_triggers"
	// UsageLimitProjects counts the live projects of one organization. It has no per-project
	// entry: only the instance default applies.
	UsageLimitProjects UsageLimitKey = "projects"
	// UsageLimitSubscriptionsPerSource counts the subscriptions of one event source: every
	// event of the source starts each of them. It has a built-in value.
	UsageLimitSubscriptionsPerSource UsageLimitKey = "subscriptions_per_source"
	// UsageLimitStoredEvents counts the events a project keeps stored. The sweep keeps every event an open
	// workflow run may still take, so retention alone does not bound them. It has a built-in value.
	UsageLimitStoredEvents UsageLimitKey = "stored_events"
)

// DefaultStoredEvents is the built-in limit of the events one project keeps stored.
const DefaultStoredEvents = 1_000_000

// Value limits.
const (
	// UsageLimitRunRetentionDays is how many days finished runs are kept.
	UsageLimitRunRetentionDays UsageLimitKey = "run_retention_days"
	// UsageLimitRecordRetentionDays is how many days the Record is kept.
	UsageLimitRecordRetentionDays UsageLimitKey = "record_retention_days"
	// UsageLimitRESTRequestsPerMinute caps REST requests per minute for a project.
	UsageLimitRESTRequestsPerMinute UsageLimitKey = "rest_requests_per_minute"
	// UsageLimitMaxDispatchPriority is the highest dispatch priority a project may use.
	UsageLimitMaxDispatchPriority UsageLimitKey = "max_dispatch_priority"
	// UsageLimitPipelineSteps is the most steps one pipeline may have.
	UsageLimitPipelineSteps UsageLimitKey = "pipeline_steps"
	// UsageLimitWorkersPerKey caps the worker streams open under one API key.
	UsageLimitWorkersPerKey UsageLimitKey = "workers_per_key"
	// UsageLimitWorkerMessagesPerSecond caps the log lines and tool messages of one worker
	// stream. Heartbeats and results are never counted.
	UsageLimitWorkerMessagesPerSecond UsageLimitKey = "worker_messages_per_second"
	// UsageLimitServeCallbacksPerSecond caps the callbacks of a project's serve() handlers.
	UsageLimitServeCallbacksPerSecond UsageLimitKey = "serve_callbacks_per_second"
)

// DefaultWorkerMessagesPerSecond is the built-in message limit of one worker stream.
const DefaultWorkerMessagesPerSecond = 200

// MinWorkerMessagesPerSecond is the lowest message limit in effect. A heartbeat waits behind the
// log lines sent before it, at most the 2,600 or so a stream's buffers hold, and has to arrive
// within the worker's lease of 90 seconds.
const MinWorkerMessagesPerSecond = 50

// usageUnlimitedWord spells "no limit" in config. Zero is rejected at load (CFG-Q6).
const usageUnlimitedWord = "unlimited"

var usageResourceKeys = []UsageLimitKey{
	UsageLimitJobs, UsageLimitEnvironments, UsageLimitMembers, UsageLimitLogDrains,
	UsageLimitChannels, UsageLimitCronSchedules, UsageLimitWorkers, UsageLimitProjects,
	UsageLimitEventTriggers, UsageLimitSubscriptionsPerSource, UsageLimitStoredEvents,
}

// usageBuiltinLimits apply to a project when neither it nor the instance default sets the
// key. "unlimited" in config lifts one.
var usageBuiltinLimits = UsageLimitSet{
	UsageLimitSubscriptionsPerSource:  {Value: 100},
	UsageLimitStoredEvents:            {Value: DefaultStoredEvents},
	UsageLimitWorkers:                 {Value: 1000},
	UsageLimitWorkersPerKey:           {Value: 100},
	UsageLimitWorkerMessagesPerSecond: {Value: DefaultWorkerMessagesPerSecond},
	UsageLimitServeCallbacksPerSecond: {Value: DefaultWorkerMessagesPerSecond},
}

// BuiltinUsageLimit returns the limit that applies when config does not set key. The second
// result is false when there is none.
func BuiltinUsageLimit(key UsageLimitKey) (UsageLimit, bool) {
	lim, ok := usageBuiltinLimits[key]
	return lim, ok
}

var usageValueKeys = []UsageLimitKey{
	UsageLimitRunRetentionDays, UsageLimitRecordRetentionDays, UsageLimitRESTRequestsPerMinute,
	UsageLimitMaxDispatchPriority, UsageLimitPipelineSteps,
	UsageLimitWorkersPerKey, UsageLimitWorkerMessagesPerSecond, UsageLimitServeCallbacksPerSecond,
}

// UsageMeterLimitKey returns the key of the limit on meter m in period p, such as
// "runs_per_month".
func UsageMeterLimitKey(m UsageMeter, p UsagePeriod) UsageLimitKey {
	return UsageLimitKey(string(m) + "_per_" + string(p))
}

// UsageResourceKeys returns every counted resource key. The caller owns the slice.
func UsageResourceKeys() []UsageLimitKey { return slices.Clone(usageResourceKeys) }

// knownUsageLimitKeys is every key config accepts.
var knownUsageLimitKeys = func() map[UsageLimitKey]struct{} {
	known := map[UsageLimitKey]struct{}{
		UsageMeterLimitKey(UsageMeterRuns, UsagePeriodDay):   {},
		UsageMeterLimitKey(UsageMeterRuns, UsagePeriodMonth): {},
	}
	for _, k := range usageResourceKeys {
		known[k] = struct{}{}
	}
	for _, k := range usageValueKeys {
		known[k] = struct{}{}
	}
	return known
}()

// unenforcedUsageLimitKeys are keys that config accepted once and that limit nothing, with what to use instead. Config
// refuses them, so an operator who sets one does not believe that it protects a project.
var unenforcedUsageLimitKeys = func() map[UsageLimitKey]string {
	keys := map[UsageLimitKey]string{
		"concurrency": "is not enforced, set max_running_runs of the project or max_concurrency of the job instead",
	}
	for _, m := range usageMeters {
		if m == UsageMeterRuns {
			continue
		}
		instead := "is not enforced, remove it"
		if m.Unit() == "microusd" {
			instead = "is not enforced, use a cost budget instead"
		}
		keys[UsageMeterLimitKey(m, UsagePeriodDay)] = instead
		keys[UsageMeterLimitKey(m, UsagePeriodMonth)] = instead
	}
	return keys
}()

// UsageLimit is one configured value. Unlimited is an explicit "no limit" that overrides the
// instance default for one project.
type UsageLimit struct {
	Value     int64
	Unlimited bool
}

// UsageLimitSet is the limits of one project, or the instance-wide default.
type UsageLimitSet map[UsageLimitKey]UsageLimit

// UsageLimits holds the instance default and every per-project set, loaded once at start
// (USE-123). It is read-only after ParseUsageLimits returns, so it is safe to share.
type UsageLimits struct {
	defaults UsageLimitSet
	projects map[string]UsageLimitSet
}

// NoUsageLimits returns a UsageLimits with nothing configured: only the built-in limits apply.
func NoUsageLimits() *UsageLimits {
	return &UsageLimits{defaults: UsageLimitSet{}, projects: map[string]UsageLimitSet{}}
}

// Lookup returns the limit that applies to projectID for key: the project's, else the
// instance default, else the built-in one. The second result is false when there is no
// limit: none of the three sets one, or config set it to unlimited (USE-Q15).
func (l *UsageLimits) Lookup(projectID string, key UsageLimitKey) (int64, bool) {
	lim, ok := l.Configured(projectID, key)
	if !ok {
		lim, ok = usageBuiltinLimits[key]
	}
	return lim.Value, ok && !lim.Unlimited
}

// Configured returns what config sets for key: the project's value, else the instance
// default. The second result is false when it sets neither.
func (l *UsageLimits) Configured(projectID string, key UsageLimitKey) (UsageLimit, bool) {
	if l == nil {
		return UsageLimit{}, false
	}
	if lim, ok := l.projects[projectID][key]; ok {
		return lim, true
	}
	lim, ok := l.defaults[key]
	return lim, ok
}

// Projects returns the project ids that have their own limit set, sorted.
func (l *UsageLimits) Projects() []string {
	if l == nil {
		return nil
	}
	ids := make([]string, 0, len(l.projects))
	for id := range l.projects {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// usageLimitsProjectsKey is the top-level key holding the per-project limits.
const usageLimitsProjectsKey = "projects"

// ParseUsageLimits reads the usage limits config:
//
//	{"default": {"runs_per_month": 100000}, "projects": {"prj_01ma47ahe7fhfrztc0j3r8me8g": {"jobs": 20}}}
//
// A project is named by its public id, as the API shows it. A value is a positive integer or the word
// "unlimited". Empty input sets nothing, which leaves the built-in limits.
// Any text that is no project id, unknown key, key of unenforcedUsageLimitKeys, zero, negative, fractional, or
// non-numeric value returns a *ConfigError whose Field names the key, and nothing is applied (USE-127).
func ParseUsageLimits(raw string) (*UsageLimits, error) {
	return parseUsageLimits(raw, storedProjectID)
}

// ParseUsageLimitsByStoredID is ParseUsageLimits for limits whose projects are named as the database names them. It
// checks no id, so nothing that an operator writes is to be read with it.
func ParseUsageLimitsByStoredID(raw string) (*UsageLimits, error) {
	return parseUsageLimits(raw, func(id string) (string, error) { return id, nil })
}

// storedProjectID reads the public id of a project as the id the database has. A limit under any other text would
// limit nothing, so it is refused.
func storedProjectID(text string) (string, error) {
	id, err := ParseID(IDPrefixProject, text)
	if err == nil && id != uuid.Nil {
		return id.String(), nil
	}
	if bare, parseErr := uuid.Parse(text); parseErr == nil {
		if public, encodeErr := EncodeID(IDPrefixProject, bare); encodeErr == nil && bare != uuid.Nil {
			return "", fmt.Errorf("names a project by its bare UUID, write its public id %s", public)
		}
	}
	return "", errors.New("is not a project id, which the API shows as prj_ and 26 characters")
}

func parseUsageLimits(raw string, readProject func(string) (string, error)) (*UsageLimits, error) {
	out := NoUsageLimits()
	if len(bytes.TrimSpace([]byte(raw))) == 0 {
		return out, nil
	}

	var top map[string]json.RawMessage
	if err := decodeUsageJSON([]byte(raw), &top); err != nil {
		return nil, &ConfigError{Field: "USAGE_LIMITS", Message: "must be a JSON object: " + err.Error()}
	}
	for key, body := range top {
		switch key {
		case "default":
			set, err := parseUsageLimitSet("default", body)
			if err != nil {
				return nil, err
			}
			out.defaults = set
		case usageLimitsProjectsKey:
			if err := out.parseProjects(body, readProject); err != nil {
				return nil, err
			}
		default:
			return nil, &ConfigError{Field: key, Message: `unknown top-level key (want "default" or "projects")`}
		}
	}
	return out, nil
}

// parseProjects reads the per-project limits. readProject gives the id that the database has for a key.
func (l *UsageLimits) parseProjects(body json.RawMessage, readProject func(string) (string, error)) error {
	var projects map[string]json.RawMessage
	if err := decodeUsageJSON(body, &projects); err != nil {
		return &ConfigError{Field: usageLimitsProjectsKey, Message: "must be an object keyed by project id"}
	}
	for name, projectBody := range projects {
		if name == "" {
			return &ConfigError{Field: usageLimitsProjectsKey, Message: "project id must not be empty"}
		}
		projectID, err := readProject(name)
		if err != nil {
			return &ConfigError{Field: "projects." + name, Message: err.Error()}
		}
		set, err := parseUsageLimitSet("projects."+name, projectBody)
		if err != nil {
			return err
		}
		l.projects[projectID] = set
	}
	return nil
}

func parseUsageLimitSet(scope string, body json.RawMessage) (UsageLimitSet, error) {
	var fields map[string]json.RawMessage
	if err := decodeUsageJSON(body, &fields); err != nil {
		return nil, &ConfigError{Field: scope, Message: "must be an object of limits"}
	}
	set := make(UsageLimitSet, len(fields))
	for name, value := range fields {
		path := scope + "." + name
		key := UsageLimitKey(name)
		if instead, ok := unenforcedUsageLimitKeys[key]; ok {
			return nil, &ConfigError{Field: path, Message: instead}
		}
		if _, ok := knownUsageLimitKeys[key]; !ok {
			return nil, &ConfigError{Field: path, Message: "unknown limit key"}
		}
		lim, err := parseUsageLimitValue(value)
		if err != nil {
			return nil, &ConfigError{Field: path, Message: err.Error()}
		}
		set[key] = lim
	}
	return set, nil
}

func parseUsageLimitValue(raw json.RawMessage) (UsageLimit, error) {
	text := string(bytes.TrimSpace(raw))
	if text == strconv.Quote(usageUnlimitedWord) {
		return UsageLimit{Unlimited: true}, nil
	}
	if text != "" && text[0] == '"' {
		return UsageLimit{}, fmt.Errorf(`must be a positive integer or "unlimited", got %s`, text)
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return UsageLimit{}, fmt.Errorf(`must be a positive integer or "unlimited", got %s`, text)
	}
	if n <= 0 {
		return UsageLimit{}, fmt.Errorf(`must be greater than zero (spell no limit as "unlimited"), got %d`, n)
	}
	return UsageLimit{Value: n}, nil
}

func decodeUsageJSON(data []byte, into any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(into); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the JSON value")
	}
	return nil
}

// UsageMode is how limits are enforced.
type UsageMode string

const (
	// UsageModeEnforce refuses a call that would pass a limit. It is the default.
	UsageModeEnforce UsageMode = "enforce"
	// UsageModeWarn lets the call through and reports the breach.
	UsageModeWarn UsageMode = "warn"
	// UsageModeDisabled skips the limit check. Meters are still recorded.
	UsageModeDisabled UsageMode = "disabled"
)

// ParseUsageMode returns the mode named s. Empty means enforce.
func ParseUsageMode(s string) (UsageMode, error) {
	switch UsageMode(s) {
	case "", UsageModeEnforce:
		return UsageModeEnforce, nil
	case UsageModeWarn:
		return UsageModeWarn, nil
	case UsageModeDisabled:
		return UsageModeDisabled, nil
	default:
		return "", &ConfigError{Field: "USAGE_ENFORCEMENT", Message: fmt.Sprintf("must be enforce, warn, or disabled, got %q", s)}
	}
}
