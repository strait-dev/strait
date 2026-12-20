package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sentinelFor returns the marker written into a secret field.
func sentinelFor(field string) string { return "SENTINEL-" + field + "-VALUE" }

// configWithSecrets sets every field tagged secret:"true" to a unique marker.
func configWithSecrets(t *testing.T) (cfg *Config, secrets []string) {
	t.Helper()
	cfg = &Config{Mode: "all", Port: 8080}
	v := reflect.ValueOf(cfg).Elem()
	var sentinels []string
	for _, f := range configFields() {
		if f.Tag.Get("secret") != "true" {
			continue
		}
		s := sentinelFor(f.Name)
		sentinels = append(sentinels, s)
		field := v.FieldByIndex(f.Index)
		switch field.Kind() {
		case reflect.String:
			field.SetString(s)
		case reflect.Slice:
			field.Set(reflect.ValueOf([]string{s}))
		default:
			t.Fatalf("secret field %s has unsupported kind %s", f.Name, field.Kind())
		}
	}
	require.NotEmpty(t, sentinels)
	return cfg, sentinels
}

func TestCFG021SecretsAreRedactedInEveryForm(t *testing.T) {
	t.Parallel()

	cfg, sentinels := configWithSecrets(t)

	//nolint:gocritic // each fmt verb is a form under test; String() would not exercise it
	forms := map[string]func() string{
		"String":            cfg.String,
		"pointer %v":        func() string { return fmt.Sprintf("%v", cfg) },
		"pointer %+v":       func() string { return fmt.Sprintf("%+v", cfg) },
		"pointer %#v":       func() string { return fmt.Sprintf("%#v", cfg) },
		"pointer %s":        func() string { return fmt.Sprint(cfg) },
		"value %v":          func() string { return fmt.Sprintf("%v", *cfg) },
		"value %+v":         func() string { return fmt.Sprintf("%+v", *cfg) },
		"value %#v":         func() string { return fmt.Sprintf("%#v", *cfg) },
		"error with %v":     func() string { return fmt.Errorf("load failed: %v", cfg).Error() },
		"wrapped error":     func() string { return errors.Join(fmt.Errorf("cfg %+v", *cfg)).Error() },
		"Redacted map %v":   func() string { return fmt.Sprintf("%v", cfg.Redacted()) },
		"json pointer":      func() string { b, err := json.Marshal(cfg); require.NoError(t, err); return string(b) },
		"json value":        func() string { b, err := json.Marshal(*cfg); require.NoError(t, err); return string(b) },
		"json indent":       func() string { b, err := json.MarshalIndent(cfg, "", " "); require.NoError(t, err); return string(b) },
		"slog json pointer": func() string { return slogOutput(slog.NewJSONHandler, cfg) },
		"slog json value":   func() string { return slogOutput(slog.NewJSONHandler, *cfg) },
		"slog text pointer": func() string { return slogOutput(slog.NewTextHandler, cfg) },
		"slog text value":   func() string { return slogOutput(slog.NewTextHandler, *cfg) },
	}
	for name, render := range forms {
		t.Run("CFG-021 "+name, func(t *testing.T) {
			t.Parallel()

			out := render()
			require.NotEmpty(t, out)
			for _, s := range sentinels {
				assert.NotContains(t, out, s)
			}
			assert.Contains(t, out, redactedValue)
		})
	}
}

func slogOutput[H slog.Handler](newHandler func(w io.Writer, o *slog.HandlerOptions) H, v any) string {
	var buf bytes.Buffer
	slog.New(newHandler(&buf, nil)).Info("config", "config", v)
	return buf.String()
}

func TestCFG022PublicFieldsAreVisibleInEveryForm(t *testing.T) {
	t.Parallel()

	cfg := &Config{Mode: "api", Port: 9191}
	assert.Contains(t, cfg.String(), "Mode=api")
	assert.Contains(t, cfg.String(), "Port=9191")
	b, err := json.Marshal(cfg)
	require.NoError(t, err)
	assert.Contains(t, string(b), `"Mode":"api"`)
	assert.Contains(t, string(b), `"Port":9191`)
}

var secretLikeName = regexp.MustCompile(`(?i)(key|secret|token|password|dsn)`)

// publicSecretLikeNames lists fields whose name looks secret but holds a public
// or non-sensitive value. Each is tagged secret:"false"; a new entry here needs a reason.
var publicSecretLikeNames = map[string]string{
	"OIDCPublicKeyPEM":             "a public key",
	"SessionPublicKeyPEM":          "a public key",
	"GRPCTLSKeyPath":               "a file path, not the key",
	"DefaultAPIKeyRateLimit":       "a request count",
	"DefaultAPIKeyRateWindowSecs":  "a number of seconds",
	"APIKeyCacheTTL":               "a duration",
	"BackpressureDefaultMaxTokens": "a count of rate limit tokens, not credentials",
	"BlobS3KMSKeyID":               "the name of a KMS key, not key material",
	"KeyProvider":                  "the name of the key provider, local or kms",
	"KMSKeyID":                     "the name of a KMS key, not key material",
}

func TestCFG023EverySecretLikeFieldIsMarked(t *testing.T) {
	t.Parallel()

	typ := reflect.TypeFor[Config]()
	for _, f := range configFields() {
		tag, tagged := f.Tag.Lookup("secret")
		if tagged {
			require.Contains(t, []string{"true", "false"}, tag, "field %s: secret tag must be true or false", f.Name)
		}
		if !secretLikeName.MatchString(f.Name) {
			continue
		}
		t.Run("CFG-023 "+f.Name, func(t *testing.T) {
			t.Parallel()

			require.True(t, tagged, "field %s looks secret: tag it secret:\"true\", or secret:\"false\" with a reason in publicSecretLikeNames", f.Name)
			if tag == "false" {
				_, listed := publicSecretLikeNames[f.Name]
				assert.True(t, listed, "field %s is tagged secret:\"false\" without a reason", f.Name)
			}
		})
	}
	for name := range publicSecretLikeNames {
		f, ok := typ.FieldByName(name)
		require.True(t, ok, "publicSecretLikeNames lists %s, which is not a Config field", name)
		assert.Equal(t, "false", f.Tag.Get("secret"), name)
	}
}

func TestCFG023EveryTaggedSecretIsHiddenFromRedacted(t *testing.T) {
	t.Parallel()

	cfg, _ := configWithSecrets(t)
	r := cfg.Redacted()
	for _, f := range configFields() {
		if f.Tag.Get("secret") == "true" {
			assert.Equal(t, redactedValue, r[f.Name], f.Name)
		} else {
			assert.NotEqual(t, redactedValue, r[f.Name], f.Name)
		}
	}
	assert.Contains(t, cfg.String(), "DatabaseURL="+redactedValue)
}

var addressName = regexp.MustCompile(`_(URL|ENDPOINT|ISSUER|DSN)$`)

// publicAddresses lists the addresses that cannot hold a password, with the reason. Any other is
// tagged secret:"true", because a URL can carry user:password@.
var publicAddresses = map[string]string{
	"OIDC_JWKS_URL":    "refused with a user or a password in it",
	"SESSION_JWKS_URL": "refused with a user or a password in it",
	"BLOB_S3_ENDPOINT": "refused with a user or a password in it",
	"OIDC_ISSUER":      "a name that every token repeats",
	"SESSION_ISSUER":   "a name that every token repeats",
	"EXTERNAL_API_URL": "sent to workers and served without sign-in",
}

func TestCFG124_EveryAddressThatCanHoldAPasswordIsSecret(t *testing.T) {
	t.Parallel()

	seen := map[string]bool{}
	for _, field := range configFields() {
		name := field.Tag.Get("env")
		if !addressName.MatchString(name) {
			continue
		}
		seen[name] = true
		secret := field.Tag.Get("secret") == "true"
		if publicAddresses[name] != "" {
			assert.False(t, secret, "%s is tagged secret and listed as public", name)
			continue
		}
		assert.True(t, secret, "%s can hold a password: tag it secret:\"true\", or list it with a reason", name)
	}
	for name := range publicAddresses {
		assert.True(t, seen[name], "%s is listed and is not a setting", name)
	}
}
