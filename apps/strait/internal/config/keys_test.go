package config

import (
	"testing"

	"strait/internal/crypto"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// PROJ-063: a deployment that requires KMS does not start on the local key, and
// no other half-set key provider configuration starts either.
func TestPROJ063KeyProviderSettings(t *testing.T) {
	refused := []struct {
		name  string
		env   map[string]string
		field string
	}{
		{name: "kms required with the default provider", env: map[string]string{"KMS_REQUIRED": "true"}, field: "KEY_PROVIDER"},
		{name: "kms required with the local provider", env: map[string]string{"KMS_REQUIRED": "true", "KEY_PROVIDER": "local"}, field: "KEY_PROVIDER"},
		{name: "unknown provider", env: map[string]string{"KEY_PROVIDER": "vault"}, field: "KEY_PROVIDER"},
		{name: "aws-kms without a key", env: map[string]string{"KEY_PROVIDER": "aws-kms"}, field: "KMS_KEY_ID"},
		{name: "kms key beside the local provider", env: map[string]string{"KMS_KEY_ID": "alias/strait"}, field: "KMS_KEY_ID"},
		{name: "environment keys beside the local provider", env: map[string]string{"KMS_ENVIRONMENT_KEY_IDS": "env_a=alias/a"}, field: "KMS_ENVIRONMENT_KEY_IDS"},
		{name: "entry without a key", env: map[string]string{"KEY_PROVIDER": "aws-kms", "KMS_KEY_ID": "alias/strait", "KMS_ENVIRONMENT_KEY_IDS": "env_a="}, field: "KMS_ENVIRONMENT_KEY_IDS"},
		{name: "entry without a separator", env: map[string]string{"KEY_PROVIDER": "aws-kms", "KMS_KEY_ID": "alias/strait", "KMS_ENVIRONMENT_KEY_IDS": "alias/a"}, field: "KMS_ENVIRONMENT_KEY_IDS"},
		{name: "environment listed twice", env: map[string]string{"KEY_PROVIDER": "aws-kms", "KMS_KEY_ID": "alias/strait", "KMS_ENVIRONMENT_KEY_IDS": "env_a=alias/a,env_a=alias/b"}, field: "KMS_ENVIRONMENT_KEY_IDS"},
	}
	for _, tc := range refused {
		t.Run("PROJ-063 refuses "+tc.name, func(t *testing.T) {
			setRequiredEnv(t)
			for key, value := range tc.env {
				t.Setenv(key, value)
			}

			_, err := Load()

			var configErr *domain.ConfigError
			require.ErrorAs(t, err, &configErr)
			assert.Equal(t, tc.field, configErr.Field)
		})
	}

	t.Run("PROJ-063 starts on the local key when KMS is not required", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("KMS_ENVIRONMENT_KEY_IDS", "")

		cfg, err := Load()

		require.NoError(t, err)
		assert.Equal(t, crypto.LocalKeyProviderName, cfg.KeyProvider)
		assert.False(t, cfg.KMSRequired)
	})

	t.Run("PROJ-063 starts on aws-kms with a key per environment", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("KMS_REQUIRED", "true")
		t.Setenv("KEY_PROVIDER", "aws-kms")
		t.Setenv("KMS_KEY_ID", "alias/strait")
		t.Setenv("KMS_ENVIRONMENT_KEY_IDS", " env_a=alias/a , env_b=alias/b ")

		cfg, err := Load()
		require.NoError(t, err)
		keys, err := cfg.KMSKeys()

		require.NoError(t, err)
		assert.Equal(t, crypto.KMSKeys{
			Default:       "alias/strait",
			ByEnvironment: map[string]string{"env_a": "alias/a", "env_b": "alias/b"},
		}, keys)
	})
}
