package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
)

// PROJ-063: a deployment that requires KMS does not start on the local key, and
// no other half-set key provider configuration starts either.
//
//nolint:paralleltest // t.Setenv cannot run in a parallel test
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
	}
	for _, tc := range refused {
		t.Run("PROJ-063 refuses "+tc.name, func(t *testing.T) {
			setRequiredEnv(t)
			for key, value := range tc.env {
				t.Setenv(key, value)
			}

			_, err := LoadForMode("")

			var configErr *domain.ConfigError
			require.ErrorAs(t, err, &configErr)
			assert.Equal(t, tc.field, configErr.Field)
		})
	}

	t.Run("PROJ-063 starts on the local key when KMS is not required", func(t *testing.T) {
		setRequiredEnv(t)

		cfg, err := LoadForMode("")

		require.NoError(t, err)
		assert.Equal(t, crypto.LocalKeyProviderName, cfg.KeyProvider)
		assert.False(t, cfg.KMSRequired)
	})

	t.Run("PROJ-063 starts on aws-kms with a default key", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("KMS_REQUIRED", "true")
		t.Setenv("KEY_PROVIDER", "aws-kms")
		t.Setenv("KMS_KEY_ID", "alias/strait")

		cfg, err := LoadForMode("")

		require.NoError(t, err)
		assert.Equal(t, crypto.KMSKeyProviderName, cfg.KeyProvider)
		assert.Equal(t, "alias/strait", cfg.KMSKeyID)
	})
}
