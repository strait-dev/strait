package config

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// hostileValues are texts a config variable should survive: Load returns a
// value or a typed error and never panics, and a string setting is not trimmed
// or altered unless documented.
func hostileValues() []string {
	return []string{
		"", " ", "  padded  ", "'single'", `"double"`, "line1\nline2", "tab\tsep", "\r\n",
		"a=b", "${HOME}", "$(whoami)", "`id`", "%s%d%n", "\U0001F600", "\x7f",
		strings.Repeat("A", 10*1024),
	}
}

// stringEnvNames lists variables whose value is plain text or an enum, so every hostile text is a valid parse.
func stringEnvNames() []string {
	var names []string
	t := reflect.TypeFor[Config]()
	for f := range t.Fields() {
		if f.Type.Kind() == reflect.String && f.Tag.Get("env") != "" && f.Tag.Get("default") == "" {
			names = append(names, f.Tag.Get("env"))
		}
	}
	return names
}

func TestCFG039HostileEnvironmentValuesNeverPanic(t *testing.T) {
	names := stringEnvNames()
	if len(names) < 20 {
		t.Fatalf("expected the plain string variables of Config, got %d", len(names))
	}
	for _, name := range names {
		for i, value := range hostileValues() {
			t.Run(fmt.Sprintf("CFG-039 %s hostile value %d", name, i), func(t *testing.T) {
				setRequiredEnv(t)
				t.Setenv(name, value)
				// Any outcome but a panic is fine: the value loads as text or a typed error is returned.
				cfg, err := LoadForMode("")
				if err == nil && cfg == nil {
					t.Fatal("Load returned neither a config nor an error")
				}
			})
		}
	}
}

func TestCFG039HostileValuesInEveryStringFieldNeverPanicValidate(t *testing.T) {
	t.Parallel()

	// A NUL byte cannot be set in the environment, so it is tried on the struct directly.
	for _, value := range append(hostileValues(), "nul\x00byte", "\x00") {
		cfg := Config{}
		v := reflect.ValueOf(&cfg).Elem()
		for _, field := range v.Fields() {
			if field.Kind() == reflect.String {
				field.SetString(value)
			} else if field.Kind() == reflect.Slice {
				field.Set(reflect.ValueOf([]string{value}))
			}
		}
		_ = cfg.Validate()
		_ = validateLoaded(&cfg)
		_ = cfg.String()
		_ = cfg.Redacted()
	}
}

func TestCFG039StringSettingsAreNotTrimmed(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("OIDC_ISSUER", "  https://issuer.example  ")
	cfg, err := LoadForMode("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.OIDCIssuer != "  https://issuer.example  " {
		t.Fatalf("string setting was altered: %q", cfg.OIDCIssuer)
	}
}

func FuzzCFG039LoadOneVariable(f *testing.F) {
	for _, v := range hostileValues() {
		f.Add(0, v)
	}
	names := append(stringEnvNames(), "PORT", "WORKER_CONCURRENCY", "HEARTBEAT_INTERVAL", "CORS_ALLOWED_ORIGINS", "LOG_LEVEL", "DB_MAX_CONNS")
	f.Fuzz(func(t *testing.T, which int, value string) {
		if strings.ContainsRune(value, 0) {
			t.Skip("NUL is not valid in an environment value")
		}
		if which < 0 {
			which = -which
		}
		setRequiredEnv(t)
		t.Setenv(names[which%len(names)], value)
		_, _ = LoadForMode("")
	})
}
