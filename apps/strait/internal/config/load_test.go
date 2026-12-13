package config

import (
	"bytes"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func loadErrorField(t *testing.T, err error) string {
	t.Helper()
	var cfgErr *domain.ConfigError
	require.ErrorAs(t, err, &cfgErr, "want a typed ConfigError")
	return cfgErr.Field
}

func TestCFG009RequiredVariableSetButEmptyIsMissing(t *testing.T) {
	required := []string{
		"DATABASE_URL", "INTERNAL_SECRET", "JWT_SIGNING_KEY", "REDIS_URL",
		"ENCRYPTION_KEY",
	}
	for _, name := range required {
		t.Run("CFG-009 "+name+" set to empty equals unset", func(t *testing.T) {
			setRequiredEnv(t)
			require.NoError(t, os.Unsetenv(name))
			_, unsetErr := LoadForMode("")
			require.Error(t, unsetErr)

			t.Setenv(name, "")
			_, emptyErr := LoadForMode("")
			require.Error(t, emptyErr)

			assert.Equal(t, unsetErr.Error(), emptyErr.Error(), "an empty value must read as missing")
			assert.Equal(t, loadErrorField(t, unsetErr), loadErrorField(t, emptyErr))
			assert.Equal(t, name, loadErrorField(t, emptyErr))
		})
	}
}

func TestCFG010PortRange(t *testing.T) {
	bad := []string{"0", "65536", "-1", "99999999999"}
	for _, port := range bad {
		t.Run("CFG-010 PORT="+port+" is rejected", func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("PORT", port)
			_, err := LoadForMode("")
			require.Error(t, err)
			assert.Equal(t, "PORT", loadErrorField(t, err))
		})
	}
	t.Run("CFG-010 PORT=abc is a parse error", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("PORT", "abc")
		_, err := LoadForMode("")
		require.Error(t, err)
	})
	for _, port := range []string{"1", "65535"} {
		t.Run("CFG-010 PORT="+port+" is accepted at the boundary", func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("PORT", port)
			_, err := LoadForMode("")
			require.NoError(t, err)
		})
	}
	t.Run("CFG-010 GRPC_PORT out of range is rejected while gRPC is on", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("GRPC_PORT", "70000")
		_, err := LoadForMode("")
		require.Error(t, err)
		assert.Equal(t, "GRPC_PORT", loadErrorField(t, err))
	})
}

func TestCFG011DatabaseURLShape(t *testing.T) {
	const password = "hunter2-pw"
	bad := map[string]string{
		"missing scheme name":      "://u:" + password + "@bad/db",
		"mysql scheme":             "mysql://u:" + password + "@host/db",
		"no scheme and no pairs":   "u:" + password + "@host:5432/db",
		"unparseable port":         "postgres://u:" + password + "@host:notaport/db?sslmode=require",
		"plain word":               "not-a-url-" + password,
		"scheme with control byte": "postgres://u:" + password + "@host/\x7fdb",
	}
	for name, raw := range bad {
		t.Run("CFG-011 "+name+" is rejected without echoing the password", func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("DATABASE_URL", raw)
			_, err := LoadForMode("")
			require.Error(t, err)
			assert.Equal(t, "DATABASE_URL", loadErrorField(t, err))
			assert.NotContains(t, err.Error(), password)
		})
	}
	good := []string{
		"postgres://u:p@localhost:5432/db?sslmode=require",
		"postgresql://localhost/db?sslmode=require",
		"host=localhost user=u dbname=db sslmode=require",
	}
	for _, raw := range good {
		t.Run("CFG-011 accepts "+strings.SplitN(raw, ":", 2)[0], func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("DATABASE_URL", raw)
			_, err := LoadForMode("")
			require.NoError(t, err)
		})
	}
}

func captureWarnings(t *testing.T) (*slog.Logger, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})), &buf
}

func lookupFrom(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		v, ok := values[name]
		return v, ok
	}
}

func TestCFG037LegacyVariableNames(t *testing.T) {
	t.Parallel()

	t.Run("CFG-037 only the old name is set: it works and logs a deprecation naming it", func(t *testing.T) {
		t.Parallel()

		logger, buf := captureWarnings(t)
		err := checkLegacyEnvNames(logger, lookupFrom(map[string]string{"EVENT_TRIGGER_RETENTION_DAYS": "77"}))
		require.NoError(t, err)
		out := buf.String()
		assert.Contains(t, out, "EVENT_TRIGGER_RETENTION_DAYS")
		assert.Contains(t, out, "EVENT_TRIGGER_RETENTION")
		// A whole-token match, so digits inside the log timestamp do not count.
		assert.NotRegexp(t, `\b77\b`, out, "the value is never logged")
	})
	t.Run("CFG-037 both set to the same setting: accepted with a warning", func(t *testing.T) {
		t.Parallel()

		logger, buf := captureWarnings(t)
		err := checkLegacyEnvNames(logger, lookupFrom(map[string]string{
			"EVENT_TRIGGER_RETENTION_DAYS": "7", "EVENT_TRIGGER_RETENTION": "168h",
		}))
		require.NoError(t, err)
		assert.Contains(t, buf.String(), "EVENT_TRIGGER_RETENTION_DAYS")
	})
	t.Run("CFG-037 both set to different values is an error naming both", func(t *testing.T) {
		t.Parallel()

		logger, _ := captureWarnings(t)
		err := checkLegacyEnvNames(logger, lookupFrom(map[string]string{
			"EVENT_TRIGGER_RETENTION_DAYS": "7", "EVENT_TRIGGER_RETENTION": "24h",
		}))
		require.Error(t, err)
		assert.Equal(t, "EVENT_TRIGGER_RETENTION", loadErrorField(t, err))
		assert.Contains(t, err.Error(), "EVENT_TRIGGER_RETENTION_DAYS")
	})
	t.Run("CFG-037 only the new name is set: silent", func(t *testing.T) {
		t.Parallel()

		logger, buf := captureWarnings(t)
		require.NoError(t, checkLegacyEnvNames(logger, lookupFrom(map[string]string{"EVENT_TRIGGER_RETENTION": "24h"})))
		assert.Empty(t, buf.String())
	})
	t.Run("CFG-037 an empty old name counts as unset", func(t *testing.T) {
		t.Parallel()

		logger, buf := captureWarnings(t)
		require.NoError(t, checkLegacyEnvNames(logger, lookupFrom(map[string]string{"EVENT_TRIGGER_RETENTION_DAYS": ""})))
		assert.Empty(t, buf.String())
	})
}

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestCFG044UnknownStraitVariables(t *testing.T) {
	environ := []string{
		"STRAIT_TYPO=top-secret-value",
		"STRAIT_ENV=production",
		"STRAIT_EDITION=cloud",
		"STRAIT_TEST_DB_MAX_CONNS=4",
		"STRAIT_CRASH_KILLS=1",
		"PATH=/usr/bin",
		"NOT_STRAIT_X=1",
	}
	t.Run("CFG-044 an unknown variable is ignored by default and warned about by name only", func(t *testing.T) {
		logger, buf := captureWarnings(t)
		require.NoError(t, checkUnknownStraitEnv(logger, environ, false))
		out := buf.String()
		assert.Contains(t, out, "STRAIT_TYPO")
		assert.NotContains(t, out, "top-secret-value")
		assert.NotContains(t, out, "STRAIT_ENV")
		assert.NotContains(t, out, "STRAIT_EDITION", "removed variables have their own warning")
		assert.NotContains(t, out, "STRAIT_TEST_DB_MAX_CONNS", "harness variables are not config")
		assert.NotContains(t, out, "NOT_STRAIT_X")
	})
	t.Run("CFG-044 strict mode fails start and lists the unknown names", func(t *testing.T) {
		logger, _ := captureWarnings(t)
		err := checkUnknownStraitEnv(logger, append(environ, "STRAIT_OTHER=1"), true)
		require.Error(t, err)
		assert.Equal(t, "STRAIT_CONFIG_STRICT", loadErrorField(t, err))
		assert.Contains(t, err.Error(), "STRAIT_OTHER, STRAIT_TYPO")
		assert.NotContains(t, err.Error(), "top-secret-value")
	})
	t.Run("CFG-044 strict mode with only known names starts", func(t *testing.T) {
		logger, _ := captureWarnings(t)
		require.NoError(t, checkUnknownStraitEnv(logger, []string{"STRAIT_ENV=production", "STRAIT_CONFIG_STRICT=true"}, true))
	})
	t.Run("CFG-044 Load honors STRAIT_CONFIG_STRICT", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("STRAIT_TYPO_FOR_TEST", "1")
		_, err := LoadForMode("")
		require.NoError(t, err, "unknown names do not stop start by default")

		t.Setenv("STRAIT_CONFIG_STRICT", "true")
		_, err = LoadForMode("")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "STRAIT_TYPO_FOR_TEST")
	})
}
