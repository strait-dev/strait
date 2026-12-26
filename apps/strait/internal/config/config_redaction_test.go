package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig_Redacted_MasksSecrets(t *testing.T) {
	t.Parallel()
	cfg := &Config{
		InternalSecret:  "super-secret-key",
		ProfilingSecret: "pprof-secret-key",
		JWTSigningKey:   "jwt-key",
		ResendAPIKey:    "re_test",
	}

	r := cfg.Redacted()
	for key, val := range r {
		str, ok := val.(string)
		if !ok {
			continue
		}
		assert.NotContains(t, []string{
			"super-secret-key",
			"pprof-secret-key",
			"jwt-key",
			"re_test",
		}, str, "key %q", key)
	}
}

func TestConfig_Redacted_PreservesPublicFields(t *testing.T) {
	t.Parallel()
	cfg := &Config{
		Mode: "all",
		Port: 8080,
	}

	r := cfg.Redacted()
	assert.Equal(t, "all", r["Mode"])
	assert.Equal(t, 8080, r["Port"])
}

func TestConfig_String_NoSecrets(t *testing.T) {
	t.Parallel()
	cfg := &Config{
		Mode:            "all",
		Port:            8080,
		InternalSecret:  "my-secret-value",
		ProfilingSecret: "pprof-secret-value",
		JWTSigningKey:   "jwt-secret-123",
		ResendAPIKey:    "re_secret",
	}

	str := cfg.String()
	secrets := []string{"my-secret-value", "pprof-secret-value", "jwt-secret-123", "re_secret"}
	for _, secret := range secrets {
		assert.NotContains(t, str, secret)
	}
}

func TestConfig_String_NoLeadingSpace(t *testing.T) {
	t.Parallel()
	cfg := &Config{
		Mode: "all",
		Port: 8080,
	}
	str := cfg.String()
	assert.False(t, strings.HasPrefix(str, " "))
	require.NotEmpty(t, str)
}

// A secret never shapes the rendered config: whatever the secret fields hold,
// it reads exactly like the config that holds none. Looking for the value in the
// text instead would fail on any secret as short as "0".
func FuzzConfig_String(f *testing.F) {
	f.Add("secret1", "secret2", "secret3")
	f.Add("0", "0", "0")

	blank := (&Config{}).String()
	f.Fuzz(func(t *testing.T, s1, s2, s3 string) {
		cfg := &Config{
			InternalSecret: s1,
			JWTSigningKey:  s2,
			ResendAPIKey:   s3,
		}
		assert.Equal(t, blank, cfg.String())
	})
}
