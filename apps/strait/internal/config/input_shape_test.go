package config

import (
	"encoding/json"
	"net/mail"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func setMinimalLoadEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
}

// A list setting is split on commas, so a stray comma makes an empty entry. The rule is the
// same one the private allowlist uses: blanks are dropped, not carried into the policy.
//
//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestCORSBlankOriginsAreDropped(t *testing.T) {
	t.Run("CFG-047 a lone comma is an empty list", func(t *testing.T) {
		setMinimalLoadEnv(t)
		t.Setenv("CORS_ALLOWED_ORIGINS", ",")
		cfg, err := LoadForMode("")
		require.NoError(t, err)
		assert.Empty(t, cfg.CORSAllowedOrigins)
	})

	t.Run("CFG-047 blanks and spaces around origins are dropped", func(t *testing.T) {
		setMinimalLoadEnv(t)
		t.Setenv("CORS_ALLOWED_ORIGINS", " https://a.example , ,https://b.example,")
		cfg, err := LoadForMode("")
		require.NoError(t, err)
		assert.Equal(t, []string{"https://a.example", "https://b.example"}, cfg.CORSAllowedOrigins)
	})

	t.Run("CFG-047 a wildcard next to a blank is still judged as a wildcard", func(t *testing.T) {
		cfg := validConfig()
		cfg.CORSAllowedOrigins = []string{"", "*"}
		cfg.CORSAllowCredentials = true
		var configErr *domain.ConfigError
		require.ErrorAs(t, validateCORSConfig(cfg), &configErr)
		assert.Equal(t, "CORS_ALLOWED_ORIGINS", configErr.Field)
	})
}

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestRouteRateLimitMultiplierZeroIsRefused(t *testing.T) {
	for _, multiplier := range []int{0, -1} {
		t.Run("CFG-048 a multiplier below one is refused with the range in the message", func(t *testing.T) {
			cfg := validConfig()
			cfg.RouteRateLimitMultiplier = multiplier
			var configErr *domain.ConfigError
			require.ErrorAs(t, validateRouteRateLimitConfig(cfg), &configErr, multiplier)
			assert.Equal(t, "ROUTE_RATE_LIMIT_MULTIPLIER", configErr.Field)
			assert.Contains(t, configErr.Message, "between 1 and 1000")
		})
	}

	t.Run("CFG-048 an unset variable loads with the default of one", func(t *testing.T) {
		setMinimalLoadEnv(t)
		cfg, err := LoadForMode("")
		require.NoError(t, err)
		assert.Equal(t, 1, cfg.RouteRateLimitMultiplier)
	})

	t.Run("CFG-048 an explicit zero from the environment is refused", func(t *testing.T) {
		setMinimalLoadEnv(t)
		t.Setenv("ROUTE_RATE_LIMIT_MULTIPLIER", "0")
		_, err := LoadForMode("")
		require.Error(t, err)
		assert.Equal(t, "ROUTE_RATE_LIMIT_MULTIPLIER", loadErrorField(t, err))
	})
}

func TestResendFromEmailShape(t *testing.T) {
	t.Parallel()

	t.Run("CFG-049 a plain address or a named address is accepted", func(t *testing.T) {
		t.Parallel()

		for _, from := range []string{
			"noreply@mail.example.com",
			"Strait <noreply@mail.example.com>",
			`"Strait, Inc." <noreply@mail.example.com>`,
			"  noreply@mail.example.com  ",
		} {
			cfg := validConfig()
			cfg.ResendAPIKey = "re_example_key"
			cfg.ResendFromEmail = from
			require.NoError(t, validateEmailConfig(cfg), from)
		}
	})

	t.Run("CFG-049 anything else is refused and the field is named", func(t *testing.T) {
		t.Parallel()

		for _, from := range []string{
			"x", "noreply", "noreply@", "@example.com", "noreply@localhost", "Strait <>", "Strait <x>",
			"a@example.com, b@example.com", "Strait noreply@example.com", "<noreply@example.com> extra",
			"Strait <noreply@example.com", "noreply@example.com>",
		} {
			for _, key := range []string{"re_example_key", ""} {
				cfg := validConfig()
				cfg.ResendAPIKey = key
				cfg.ResendFromEmail = from
				var configErr *domain.ConfigError
				require.ErrorAs(t, validateEmailConfig(cfg), &configErr, "%q with key %q", from, key)
				assert.Equal(t, "RESEND_FROM_EMAIL", configErr.Field, from)
			}
		}
	})

	t.Run("CFG-049 no address and no key is allowed", func(t *testing.T) {
		t.Parallel()

		cfg := validConfig()
		require.NoError(t, validateEmailConfig(cfg))
	})
}

// The server and the dashboard send from the same setting, so they read it by one rule. The
// dashboard's test reads the same table (apps/app/src/lib/__tests__/resend.server.test.ts).
func TestResendFromEmailSharedTable(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("testdata/from_addresses.json")
	require.NoError(t, err)
	var table struct{ Accepted, Refused []string }
	require.NoError(t, json.Unmarshal(raw, &table)) //nolint:musttag // decodes by field name on purpose
	require.NotEmpty(t, table.Accepted)
	require.NotEmpty(t, table.Refused)

	t.Run("CFG-052 an accepted value is one address that net/mail reads the same way", func(t *testing.T) {
		t.Parallel()
		for _, from := range table.Accepted {
			trimmed := strings.Trim(from, asciiSpace)
			assert.True(t, isFromAddress(trimmed), "%q", from)
			parsed, err := mail.ParseAddress(trimmed)
			if assert.NoError(t, err, "%q", from) {
				assert.Contains(t, trimmed, parsed.Address, "the address is written bare: %q", from)
			}
		}
	})

	t.Run("CFG-052 a refused value", func(t *testing.T) {
		t.Parallel()
		for _, from := range table.Refused {
			assert.False(t, isFromAddress(strings.Trim(from, asciiSpace)), "%q", from)
		}
	})
}

// Go and JavaScript disagree on which characters a trim removes (U+0085,
// U+FEFF), so both trim ASCII whitespace only and refuse what cannot be seen.
// The dashboard's test reads the same table.
func TestResendFromEmailInvisibleCharacters(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("testdata/from_addresses.json")
	require.NoError(t, err)
	var table struct {
		ASCIIPadded []string `json:"ascii_padded"`
		Invisible   []string `json:"invisible"`
	}
	require.NoError(t, json.Unmarshal(raw, &table))
	require.NotEmpty(t, table.ASCIIPadded)
	require.NotEmpty(t, table.Invisible)

	validate := func(from string) error {
		cfg := validConfig()
		cfg.ResendAPIKey = "re_example_key"
		cfg.ResendFromEmail = from
		return validateEmailConfig(cfg)
	}

	t.Run("CFG-053 ASCII whitespace around the address is trimmed", func(t *testing.T) {
		t.Parallel()
		for _, from := range table.ASCIIPadded {
			assert.NoError(t, validate(from), "%q", from)
		}
	})

	t.Run("CFG-053 a control, format, or non ASCII space character is refused", func(t *testing.T) {
		t.Parallel()
		for _, from := range table.Invisible {
			var configErr *domain.ConfigError
			if assert.ErrorAs(t, validate(from), &configErr, "%q", from) {
				assert.Equal(t, "RESEND_FROM_EMAIL", configErr.Field, "%q", from)
			}
		}
	})
}
