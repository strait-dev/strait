package usage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strconv"
)

// LimitKey names one per-project limit in config.
type LimitKey string

// Counted resources. They have no period (USE-Q16): the limit is the most rows a project
// may hold at once.
const (
	LimitJobs          LimitKey = "jobs"
	LimitEnvironments  LimitKey = "environments"
	LimitMembers       LimitKey = "members"
	LimitLogDrains     LimitKey = "log_drains"
	LimitChannels      LimitKey = "channels"
	LimitCronSchedules LimitKey = "cron_schedules"
	LimitWorkers       LimitKey = "workers"
	// LimitProjects counts the live projects of one organization. It has no per-project
	// entry: only the instance default applies.
	LimitProjects LimitKey = "projects"
)

// Value limits.
const (
	// LimitConcurrency caps runs executing at once for a project.
	LimitConcurrency LimitKey = "concurrency"
	// LimitRunRetentionDays is how many days finished runs are kept.
	LimitRunRetentionDays LimitKey = "run_retention_days"
	// LimitRecordRetentionDays is how many days the Record is kept.
	LimitRecordRetentionDays LimitKey = "record_retention_days"
	// LimitRESTRequestsPerMinute caps REST requests per minute for a project.
	LimitRESTRequestsPerMinute LimitKey = "rest_requests_per_minute"
	// LimitMaxDispatchPriority is the highest dispatch priority a project may use.
	LimitMaxDispatchPriority LimitKey = "max_dispatch_priority"
	// LimitPipelineSteps is the most steps one pipeline may have.
	LimitPipelineSteps LimitKey = "pipeline_steps"
)

// unlimitedWord spells "no limit" in config. Zero is rejected at load (CFG-Q6).
const unlimitedWord = "unlimited"

var resourceKeys = []LimitKey{
	LimitJobs, LimitEnvironments, LimitMembers, LimitLogDrains,
	LimitChannels, LimitCronSchedules, LimitWorkers, LimitProjects,
}

var valueKeys = []LimitKey{
	LimitConcurrency, LimitRunRetentionDays, LimitRecordRetentionDays, LimitRESTRequestsPerMinute,
	LimitMaxDispatchPriority, LimitPipelineSteps,
}

// MeterLimitKey returns the key of the limit on meter m in period p, such as
// "runs_per_month".
func MeterLimitKey(m Meter, p Period) LimitKey {
	return LimitKey(string(m) + "_per_" + string(p))
}

// ResourceKeys returns every counted resource key. The caller owns the slice.
func ResourceKeys() []LimitKey { return slices.Clone(resourceKeys) }

// knownLimitKeys is every key config accepts.
var knownLimitKeys = func() map[LimitKey]struct{} {
	known := make(map[LimitKey]struct{})
	for _, m := range allMeters {
		known[MeterLimitKey(m, PeriodDay)] = struct{}{}
		known[MeterLimitKey(m, PeriodMonth)] = struct{}{}
	}
	for _, k := range resourceKeys {
		known[k] = struct{}{}
	}
	for _, k := range valueKeys {
		known[k] = struct{}{}
	}
	return known
}()

// Limit is one configured value. Unlimited is an explicit "no limit" that overrides the
// instance default for one project.
type Limit struct {
	Value     int64
	Unlimited bool
}

// LimitSet is the limits of one project, or the instance-wide default.
type LimitSet map[LimitKey]Limit

// Limits holds the instance default and every per-project set, loaded once at start
// (USE-123). It is read-only after ParseLimits returns, so it is safe to share.
type Limits struct {
	defaults LimitSet
	projects map[string]LimitSet
}

// NoLimits returns a Limits with nothing configured: no project is limited (USE-Q15).
func NoLimits() *Limits {
	return &Limits{defaults: LimitSet{}, projects: map[string]LimitSet{}}
}

// Lookup returns the limit that applies to projectID for key. The second result is false
// when there is no limit: neither the project nor the instance default sets one, or the
// project set it to unlimited (USE-Q15).
func (l *Limits) Lookup(projectID string, key LimitKey) (int64, bool) {
	if l == nil {
		return 0, false
	}
	if set, ok := l.projects[projectID]; ok {
		if lim, ok := set[key]; ok {
			return lim.Value, !lim.Unlimited
		}
	}
	if lim, ok := l.defaults[key]; ok {
		return lim.Value, !lim.Unlimited
	}
	return 0, false
}

// Projects returns the project ids that have their own limit set, sorted.
func (l *Limits) Projects() []string {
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

// ParseLimits reads the usage limits config:
//
//	{"default": {"runs_per_month": 100000}, "projects": {"<project id>": {"jobs": 20}}}
//
// A value is a positive integer or the word "unlimited". Empty input means no limits.
// Any unknown key, zero, negative, fractional, or non-numeric value returns a
// *ConfigError naming the key, and nothing is applied (USE-127).
func ParseLimits(raw string) (*Limits, error) {
	out := NoLimits()
	if len(bytes.TrimSpace([]byte(raw))) == 0 {
		return out, nil
	}

	var top map[string]json.RawMessage
	if err := decodeStrict([]byte(raw), &top); err != nil {
		return nil, &ConfigError{Key: "USAGE_LIMITS", Message: "must be a JSON object: " + err.Error()}
	}
	for key, body := range top {
		switch key {
		case "default":
			set, err := parseLimitSet("default", body)
			if err != nil {
				return nil, err
			}
			out.defaults = set
		case "projects":
			var projects map[string]json.RawMessage
			if err := decodeStrict(body, &projects); err != nil {
				return nil, &ConfigError{Key: "projects", Message: "must be an object keyed by project id"}
			}
			for projectID, projectBody := range projects {
				if projectID == "" {
					return nil, &ConfigError{Key: "projects", Message: "project id must not be empty"}
				}
				set, err := parseLimitSet("projects."+projectID, projectBody)
				if err != nil {
					return nil, err
				}
				out.projects[projectID] = set
			}
		default:
			return nil, &ConfigError{Key: key, Message: `unknown top-level key (want "default" or "projects")`}
		}
	}
	return out, nil
}

func parseLimitSet(scope string, body json.RawMessage) (LimitSet, error) {
	var fields map[string]json.RawMessage
	if err := decodeStrict(body, &fields); err != nil {
		return nil, &ConfigError{Key: scope, Message: "must be an object of limits"}
	}
	set := make(LimitSet, len(fields))
	for name, value := range fields {
		path := scope + "." + name
		key := LimitKey(name)
		if _, ok := knownLimitKeys[key]; !ok {
			return nil, &ConfigError{Key: path, Message: "unknown limit key"}
		}
		lim, err := parseLimitValue(value)
		if err != nil {
			return nil, &ConfigError{Key: path, Message: err.Error()}
		}
		set[key] = lim
	}
	return set, nil
}

func parseLimitValue(raw json.RawMessage) (Limit, error) {
	text := string(bytes.TrimSpace(raw))
	if text == strconv.Quote(unlimitedWord) {
		return Limit{Unlimited: true}, nil
	}
	if len(text) > 0 && text[0] == '"' {
		return Limit{}, fmt.Errorf(`must be a positive integer or "unlimited", got %s`, text)
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return Limit{}, fmt.Errorf(`must be a positive integer or "unlimited", got %s`, text)
	}
	if n <= 0 {
		return Limit{}, fmt.Errorf(`must be greater than zero (spell no limit as "unlimited"), got %d`, n)
	}
	return Limit{Value: n}, nil
}

func decodeStrict(data []byte, into any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(into); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the JSON value")
	}
	return nil
}

// Mode is how limits are enforced.
type Mode string

const (
	// ModeEnforce refuses a call that would pass a limit. It is the default.
	ModeEnforce Mode = "enforce"
	// ModeWarn lets the call through and reports the breach.
	ModeWarn Mode = "warn"
	// ModeDisabled skips the limit check. Meters are still recorded.
	ModeDisabled Mode = "disabled"
)

// ParseMode returns the mode named s. Empty means enforce.
func ParseMode(s string) (Mode, error) {
	switch Mode(s) {
	case "", ModeEnforce:
		return ModeEnforce, nil
	case ModeWarn:
		return ModeWarn, nil
	case ModeDisabled:
		return ModeDisabled, nil
	default:
		return "", &ConfigError{Key: "USAGE_ENFORCEMENT", Message: fmt.Sprintf("must be enforce, warn, or disabled, got %q", s)}
	}
}
