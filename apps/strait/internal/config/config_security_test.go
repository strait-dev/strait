package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setRequiredRuntimeEnv(t *testing.T) {
	t.Helper()
	t.Setenv("REDIS_URL", "redis://localhost:6379")
	t.Setenv("ENCRYPTION_KEY", "0123456789abcdef0123456789abcdef")
}

func TestCORS_WildcardWithCredentials_Rejected_CFG025(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
	t.Setenv("CORS_ALLOWED_ORIGINS", "*")
	t.Setenv("CORS_ALLOW_CREDENTIALS", "true")

	_, err := LoadForMode("")
	require.Error(t,
		err,
	)

	want := "config CORS_ALLOWED_ORIGINS: wildcard origin (*) is not allowed when CORS_ALLOW_CREDENTIALS is true"
	assert.Equal(t,
		want,

		err.Error())
}

func TestCORS_WildcardWithoutCredentials_Allowed(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
	t.Setenv("CORS_ALLOWED_ORIGINS", "*")
	t.Setenv("CORS_ALLOW_CREDENTIALS", "false")
	t.Setenv("STRAIT_ENV", "development")

	cfg, err := LoadForMode("")
	require.NoError(
		t,

		err)
	assert.False(t,
		len(cfg.CORSAllowedOrigins) != 1 || cfg.CORSAllowedOrigins[0] != "*")
}

func TestCORS_EmptyOrigins_Allowed(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
	t.Setenv("CORS_ALLOWED_ORIGINS", "")

	cfg, err := LoadForMode("")
	require.NoError(
		t,

		err)
	assert.Empty(t, cfg.
		CORSAllowedOrigins)
}

func TestInternalSecret_TooShort_Rejected_CFG019(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "short-15-chars!") // exactly 15 chars
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)

	_, err := LoadForMode("")
	require.Error(t,
		err,
	)

	want := "config INTERNAL_SECRET: must be at least 16 characters"
	assert.Equal(t,
		want,

		err.Error())
}

func TestInternalSecret_MinLength_Accepted(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "exactly-16-chars") // exactly 16 chars
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)

	_, err := LoadForMode("")
	require.NoError(
		t,

		err)
}

func TestInternalSecret_Long_Accepted(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "this-is-a-very-long-secret-value-for-testing")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)

	_, err := LoadForMode("")
	require.NoError(
		t,

		err)
}

func TestDevelopmentPlaceholderSecrets_RejectedOutsideDevelopment(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "local-dev-internal-secret-change-me")
	t.Setenv("JWT_SIGNING_KEY", "local-dev-jwt-signing-key-change-me-32chars")
	setRequiredRuntimeEnv(t)
	t.Setenv("STRAIT_ENV", "production")

	_, err := LoadForMode("")
	require.Error(t, err)
	assert.Equal(t, "INTERNAL_SECRET", loadErrorField(t, err))

	t.Setenv("INTERNAL_SECRET", "a-production-secret-value-long-enough")
	_, err = LoadForMode("")
	require.Error(t, err)
	assert.Equal(t, "JWT_SIGNING_KEY", loadErrorField(t, err))

	t.Setenv("STRAIT_ENV", "development")
	t.Setenv("INTERNAL_SECRET", "local-dev-internal-secret-change-me")
	cfg, err := LoadForMode("")
	require.NoError(t, err)
	assert.Equal(t, "local-dev-internal-secret-change-me", cfg.InternalSecret)
}

func TestCORS_Wildcard_RejectedInProduction(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
	t.Setenv("CORS_ALLOWED_ORIGINS", "*")
	t.Setenv("STRAIT_ENV", "production")

	_, err := LoadForMode("")
	require.Error(t,
		err,
	)

	want := "config CORS_ALLOWED_ORIGINS: wildcard origin (*) is not allowed in non-development environments"
	assert.Equal(t,
		want,

		err.Error())
}

func TestSSLMode_Disable_RejectedInProduction_CFG026(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=disable")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
	t.Setenv("STRAIT_ENV", "production")

	_, err := LoadForMode("")
	require.Error(t,
		err,
	)

	want := "config DATABASE_URL: sslmode=disable is not allowed in non-development environments; use require, verify-ca, or verify-full"
	assert.Equal(t,
		want,

		err.Error())
}

func TestSSLMode_Unset_RejectedInProduction(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
	t.Setenv("STRAIT_ENV", "production")

	_, err := LoadForMode("")
	require.Error(t, err)

	want := "config DATABASE_URL: sslmode must be set to require, verify-ca, or verify-full in non-development environments (an unset sslmode defaults to 'prefer' and can use an unencrypted connection)"
	assert.Equal(t, want, err.Error())
}

func TestValidateDatabaseSSLMode_UnsetRejectedOutsideDevelopment(t *testing.T) {
	t.Parallel()

	err := ValidateDatabaseSSLMode("DATABASE_URL", "postgres://localhost:5432/test", "production", false)
	require.Error(t, err)

	want := "config DATABASE_URL: sslmode must be set to require, verify-ca, or verify-full in non-development environments (an unset sslmode defaults to 'prefer' and can use an unencrypted connection)"
	assert.Equal(t, want, err.Error())
}

// The purge connection carries a database password too, so it follows the same
// TLS rule as DATABASE_URL.
func TestSSLMode_PurgeURL_FollowsTheDatabaseURLRule(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("DATABASE_PURGE_URL", "postgres://strait_purge@localhost:5432/test?sslmode=disable")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
	t.Setenv("STRAIT_ENV", "production")

	_, err := LoadForMode("")
	require.Error(t, err)
	assert.Equal(t, "DATABASE_PURGE_URL", loadErrorField(t, err))

	t.Setenv("DATABASE_PURGE_URL", "postgres://strait_purge@localhost:5432/test?sslmode=verify-full")
	cfg, err := LoadForMode("")
	require.NoError(t, err)
	assert.Equal(t, "postgres://strait_purge@localhost:5432/test?sslmode=verify-full", cfg.DatabasePurgeURL)
}

// DATABASE_ALLOW_INSECURE_LOCAL opens sslmode=disable only when every server the
// driver would try is local, however the URL names it.
func TestDatabaseAllowInsecureLocal_Hosts(t *testing.T) {
	t.Parallel()

	allowed := map[string]string{
		"loopback name":        "postgres://u@localhost:5432/db?sslmode=disable",
		"loopback v4":          "postgres://u@127.0.0.1/db?sslmode=disable",
		"loopback v4 range":    "postgres://u@127.5.6.7/db?sslmode=disable",
		"loopback v6":          "postgres://u@[::1]:5432/db?sslmode=disable",
		"compose service":      "postgres://u:p@postgres:5432/db?sslmode=disable",
		"compose underscore":   "postgres://u@strait_postgres/db?sslmode=disable",
		"postgresql scheme":    "postgresql://u@postgres/db?sslmode=disable",
		"loopback in params":   "postgres:///db?host=::1&sslmode=disable",
		"every host local":     "postgres://u@postgres,localhost/db?sslmode=disable",
		"socket in the params": "postgres:///db?host=/var/run/postgresql&sslmode=disable",
	}
	for name, databaseURL := range allowed {
		t.Run("allowed "+name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, ValidateDatabaseSSLMode("DATABASE_URL", databaseURL, "production", true))
			require.Error(t, ValidateDatabaseSSLMode("DATABASE_URL", databaseURL, "production", false), "off by default")
		})
	}

	refused := map[string]string{
		"public name":                       "postgres://u@db.example.com/db?sslmode=disable",
		"trailing dot":                      "postgres://u@postgres./db?sslmode=disable",
		"private address":                   "postgres://u@10.0.0.5/db?sslmode=disable",
		"public address":                    "postgres://u@203.0.113.9/db?sslmode=disable",
		"public v6, which is dotless":       "postgres://u@[2001:db8::1]/db?sslmode=disable",
		"address as one number":             "postgres://u@134744072/db?sslmode=disable",
		"address in hex":                    "postgres://u@0x08080808/db?sslmode=disable",
		"unspecified address":               "postgres://u@0.0.0.0/db?sslmode=disable",
		"host parameter wins":               "postgres://u@localhost/db?host=db.example.com&sslmode=disable",
		"second host is remote":             "postgres://u@localhost,db.example.com/db?sslmode=disable",
		"no host, so the environment picks": "postgres:///db?sslmode=disable",
		"keyword form":                      "host=postgres user=u sslmode=disable",
		"prefer on a local host":            "postgres://u@postgres/db?sslmode=prefer",
		"unset on a local host":             "postgres://u@postgres/db",
	}
	for name, databaseURL := range refused {
		t.Run("refused "+name, func(t *testing.T) {
			t.Parallel()
			require.Error(t, ValidateDatabaseSSLMode("DATABASE_URL", databaseURL, "production", true))
		})
	}
}

// A keyword string whose sslmode reads as secure but that the driver would
// connect in plaintext is refused, with or without the opt-out.
func TestSSLMode_KeywordFormsTheDriverReadsAsPlaintext(t *testing.T) {
	t.Parallel()

	for name, databaseURL := range map[string]string{
		"quoted disable":   "host=db.example.com user=u sslmode='disable'",
		"repeated sslmode": "host=db.example.com user=u sslmode=require sslmode=disable",
		"uppercase key":    "host=db.example.com user=u SSLMODE=require",
		"spaced override":  "host=db.example.com user=u sslmode=require sslmode = disable",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Error(t, ValidateDatabaseSSLMode("DATABASE_URL", databaseURL, "production", false))
			require.Error(t, ValidateDatabaseSSLMode("DATABASE_URL", databaseURL, "production", true))
		})
	}
}

// The direct and purge connections follow the same rule as DATABASE_URL.
func TestSSLMode_EveryDatabaseURLFollowsTheRule(t *testing.T) {
	for _, field := range []string{"DATABASE_DIRECT_URL", "DATABASE_PURGE_URL"} {
		t.Run(field, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://u@postgres:5432/test?sslmode=disable")
			t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
			t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
			setRequiredRuntimeEnv(t)
			t.Setenv("STRAIT_ENV", "production")
			t.Setenv("DATABASE_ALLOW_INSECURE_LOCAL", "true")
			t.Setenv(field, "postgres://u@db.example.com:5432/test?sslmode=disable")

			_, err := LoadForMode("")
			require.Error(t, err)
			assert.Equal(t, field, loadErrorField(t, err))

			t.Setenv(field, "postgres://u@postgres:5432/test?sslmode=disable")
			_, err = LoadForMode("")
			require.NoError(t, err)
		})
	}
}

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestOperatorAlertWebhookURL(t *testing.T) {
	setEnv := func(t *testing.T, value, environment string) {
		t.Helper()
		t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
		t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
		t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
		setRequiredRuntimeEnv(t)
		t.Setenv("STRAIT_ENV", environment)
		t.Setenv("OPERATOR_ALERT_WEBHOOK_URL", value)
	}
	for name, value := range map[string]string{
		"plaintext":   "http://hooks.example.com/services/token",
		"userinfo":    "https://user:token@hooks.example.com/services",
		"relative":    "/services/token",
		"unknown url": "file:///etc/passwd",
	} {
		t.Run("refused "+name, func(t *testing.T) {
			setEnv(t, value, "production")
			_, err := LoadForMode("")
			require.Error(t, err)
			assert.Equal(t, "OPERATOR_ALERT_WEBHOOK_URL", loadErrorField(t, err))
			assert.NotContains(t, err.Error(), "token")
		})
	}
	t.Run("accepted https", func(t *testing.T) {
		setEnv(t, "https://hooks.example.com/services/token", "production")
		_, err := LoadForMode("")
		require.NoError(t, err)
	})
	t.Run("accepted http in development", func(t *testing.T) {
		setEnv(t, "http://localhost:9000/hook", "development")
		_, err := LoadForMode("")
		require.NoError(t, err)
	})
}

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestResendFromEmailRequiredWithAPIKey(t *testing.T) {
	setEnv := func(t *testing.T, apiKey, from string) {
		t.Helper()
		t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
		t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
		t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
		setRequiredRuntimeEnv(t)
		t.Setenv("RESEND_API_KEY", apiKey)
		t.Setenv("RESEND_FROM_EMAIL", from)
	}
	t.Run("key without a from address is refused", func(t *testing.T) {
		setEnv(t, "re_example_key", "")
		_, err := LoadForMode("")
		require.Error(t, err)
		assert.Equal(t, "RESEND_FROM_EMAIL", loadErrorField(t, err))
	})
	t.Run("blank from address is refused", func(t *testing.T) {
		setEnv(t, "re_example_key", "   ")
		_, err := LoadForMode("")
		require.Error(t, err)
		assert.Equal(t, "RESEND_FROM_EMAIL", loadErrorField(t, err))
	})
	t.Run("key with a from address is accepted", func(t *testing.T) {
		setEnv(t, "re_example_key", "noreply@mail.example.com")
		_, err := LoadForMode("")
		require.NoError(t, err)
	})
	t.Run("no key needs no from address", func(t *testing.T) {
		setEnv(t, "", "")
		cfg, err := LoadForMode("")
		require.NoError(t, err)
		assert.Empty(t, cfg.ResendFromEmail)
	})
}

func TestSSLMode_Disable_AllowedInDev(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=disable")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
	t.Setenv("STRAIT_ENV", "development")

	_, err := LoadForMode("")
	require.NoError(
		t,

		err)
}

func TestCORS_ExplicitOrigins_Allowed(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/test?sslmode=require")
	t.Setenv("INTERNAL_SECRET", "test-secret-value-long-enough")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	setRequiredRuntimeEnv(t)
	t.Setenv("CORS_ALLOWED_ORIGINS", "https://app.strait.dev,https://dashboard.strait.dev")
	t.Setenv("CORS_ALLOW_CREDENTIALS", "true")

	cfg, err := LoadForMode("")
	require.NoError(
		t,

		err)
	assert.Len(t, cfg.
		CORSAllowedOrigins,
		2)
}
