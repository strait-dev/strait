package config

import (
	"fmt"
	"log/slog"
	"net/url"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"strait/internal/domain"
)

// validateDatabaseURLShape never echoes the URL in its error: it holds the password.
func validateDatabaseURLShape(cfg *Config) error {
	raw := strings.TrimSpace(cfg.DatabaseURL)
	bad := func(msg string) error {
		return &domain.ConfigError{Field: "DATABASE_URL", Message: msg}
	}
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return bad("is not a valid postgres:// or postgresql:// URL")
		}
		if u.Scheme != "postgres" && u.Scheme != "postgresql" {
			return bad("must use the postgres:// or postgresql:// scheme")
		}
		return nil
	}
	// libpq key/value form: at least one key=value pair, such as host=db.
	for _, field := range strings.Fields(raw) {
		if k, _, ok := strings.Cut(field, "="); ok && k != "" {
			return nil
		}
	}
	return bad("must be a postgres:// or postgresql:// URL, or a key=value connection string")
}

func validatePortConfig(cfg *Config) error {
	if cfg.Port < 1 || cfg.Port > 65535 {
		return &domain.ConfigError{Field: "PORT", Message: "must be between 1 and 65535"}
	}
	if cfg.GRPCEnabled && (cfg.GRPCPort < 1 || cfg.GRPCPort > 65535) {
		return &domain.ConfigError{Field: "GRPC_PORT", Message: "must be between 1 and 65535"}
	}
	return nil
}

var clickHouseURLSchemes = map[string]bool{"clickhouse": true, "tcp": true, "http": true, "https": true}

// validateClickHouseURLShape checks a ClickHouse URL whenever one is set, even
// while the exporter is off. The message never carries the URL (userinfo).
func validateClickHouseURLShape(cfg *Config) error {
	if cfg.ClickHouseURL == "" {
		return nil
	}
	u, err := url.Parse(cfg.ClickHouseURL)
	if err != nil || u.Host == "" || !clickHouseURLSchemes[u.Scheme] {
		return &domain.ConfigError{Field: "CLICKHOUSE_URL", Message: "must be a clickhouse://, tcp://, http:// or https:// URL with a host"}
	}
	return nil
}

// minProfilingSecretLen is the shortest secret that may guard the profiling endpoints.
const minProfilingSecretLen = 16

func validateProfilingSecretRequired(cfg *Config) error {
	if cfg.ProfilingEnabled && len(cfg.ProfilingSecret) < minProfilingSecretLen {
		return &domain.ConfigError{Field: "STRAIT_PROFILING_SECRET", Message: "must be set to at least 16 characters when STRAIT_PROFILING_ENABLED=true"}
	}
	return nil
}

// legacyEnvName pairs a deprecated variable with the one that replaced it.
type legacyEnvName struct {
	Old, New string
	// Same reports whether the two raw values mean the same setting.
	Same func(oldValue, newValue string) bool
}

var legacyEnvNames = []legacyEnvName{
	{Old: "EVENT_TRIGGER_RETENTION_DAYS", New: "EVENT_TRIGGER_RETENTION", Same: func(oldValue, newValue string) bool {
		days, err := strconv.Atoi(strings.TrimSpace(oldValue))
		if err != nil {
			return false
		}
		d, err := time.ParseDuration(strings.TrimSpace(newValue))
		return err == nil && time.Duration(days)*24*time.Hour == d
	}},
	{Old: "SEQUIN_BATCH_SIZE", New: "CDC_BATCH_SIZE", Same: sameInt},
	{Old: "SEQUIN_WAIT_TIME_MS", New: "CDC_WAIT_TIME_MS", Same: sameInt},
}

func sameInt(a, b string) bool {
	x, errA := strconv.Atoi(strings.TrimSpace(a))
	y, errB := strconv.Atoi(strings.TrimSpace(b))
	return errA == nil && errB == nil && x == y
}

// checkLegacyEnvNames applies the precedence for variables that were renamed:
// the new name wins; the old name alone still works and logs one deprecation
// warning; both set to different values is an error, so a stale old name can
// never silently override or be overridden. Only names are logged, never values.
func checkLegacyEnvNames(logger *slog.Logger, lookup func(string) (string, bool)) error {
	for _, l := range legacyEnvNames {
		oldValue, oldSet := lookup(l.Old)
		newValue, newSet := lookup(l.New)
		oldSet = oldSet && oldValue != ""
		newSet = newSet && newValue != ""
		switch {
		case oldSet && newSet && !l.Same(oldValue, newValue):
			return &domain.ConfigError{Field: l.New, Message: fmt.Sprintf("conflicts with the deprecated %s set to a different value; remove %s", l.Old, l.Old)}
		case oldSet && newSet:
			logger.Warn("deprecated environment variable is set next to its replacement; remove the old name",
				"variable", l.Old, "replacement", l.New)
		case oldSet:
			logger.Warn("deprecated environment variable is in use; switch to its replacement",
				"variable", l.Old, "replacement", l.New)
		}
	}
	return nil
}

// harnessEnvPrefixes are STRAIT_ variables read by test harnesses, not by Config.
var harnessEnvPrefixes = []string{"STRAIT_TEST_", "STRAIT_E2E", "STRAIT_CRASH", "STRAIT_TIMELINE_"}

// configFields lists every setting of Config, including those of embedded
// structs and without the embedded structs themselves.
func configFields() []reflect.StructField {
	return slices.DeleteFunc(reflect.VisibleFields(reflect.TypeFor[Config]()), func(f reflect.StructField) bool {
		return f.Anonymous
	})
}

// KnownConfigEnvNames returns every environment variable name the Config struct reads.
func KnownConfigEnvNames() []string {
	fields := configFields()
	names := make([]string, 0, len(fields))
	for _, f := range fields {
		if name := f.Tag.Get("env"); name != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// unknownStraitEnvNames returns the STRAIT_ variables in environ that neither
// Config nor a harness reads, sorted. A misspelled name would otherwise be
// ignored without a trace.
func unknownStraitEnvNames(environ []string) []string {
	known := make(map[string]bool)
	for _, n := range KnownConfigEnvNames() {
		known[n] = true
	}
	for _, n := range removedEnvVars {
		known[n] = true
	}
	var unknown []string
outer:
	for _, kv := range environ {
		name, _, _ := strings.Cut(kv, "=")
		if !strings.HasPrefix(name, "STRAIT_") || known[name] {
			continue
		}
		for _, prefix := range harnessEnvPrefixes {
			if strings.HasPrefix(name, prefix) {
				continue outer
			}
		}
		unknown = append(unknown, name)
	}
	sort.Strings(unknown)
	return unknown
}

// checkUnknownStraitEnv warns about each unknown STRAIT_ variable, and fails
// start when STRAIT_CONFIG_STRICT is true. Names only; values can be secrets.
func checkUnknownStraitEnv(logger *slog.Logger, environ []string, strict bool) error {
	unknown := unknownStraitEnvNames(environ)
	for _, name := range unknown {
		logger.Warn("unknown STRAIT_ environment variable is ignored; check the spelling", "variable", name)
	}
	if strict && len(unknown) > 0 {
		return &domain.ConfigError{Field: "STRAIT_CONFIG_STRICT", Message: "unknown STRAIT_ variables are set: " + strings.Join(unknown, ", ")}
	}
	return nil
}
