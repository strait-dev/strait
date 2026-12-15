package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestBlobConfig(t *testing.T) {
	t.Run("DB-080 object storage is off by default", func(t *testing.T) {
		setRequiredEnv(t)

		cfg, err := LoadForMode("")
		require.NoError(t, err)

		assert.Zero(t, cfg.BlobConfig)
	})

	t.Run("DB-080 the settings load and are listed as config variables", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("BLOB_S3_BUCKET", "values")
		t.Setenv("BLOB_S3_ENDPOINT", "http://localhost:4566")
		t.Setenv("BLOB_S3_REGION", "us-east-1")
		t.Setenv("BLOB_S3_KMS_KEY_ID", "alias/values")

		cfg, err := LoadForMode("")
		require.NoError(t, err)

		assert.Equal(t, BlobConfig{
			BlobS3Bucket:   "values",
			BlobS3Endpoint: "http://localhost:4566",
			BlobS3Region:   "us-east-1",
			BlobS3KMSKeyID: "alias/values",
		}, cfg.BlobConfig)
		assert.Subset(t, KnownConfigEnvNames(),
			[]string{"BLOB_S3_BUCKET", "BLOB_S3_ENDPOINT", "BLOB_S3_REGION", "BLOB_S3_KMS_KEY_ID"})
		assert.Equal(t, "values", cfg.Redacted()["BlobS3Bucket"])
		assert.NotContains(t, cfg.Redacted(), "BlobConfig")
	})

	t.Run("DB-080 unusable settings fail start without repeating the endpoint", func(t *testing.T) {
		for name, tc := range map[string]struct {
			cfg   BlobConfig
			field string
		}{
			"endpoint without a bucket": {BlobConfig{BlobS3Endpoint: "https://s3.example"}, "BLOB_S3_ENDPOINT"},
			"region without a bucket":   {BlobConfig{BlobS3Region: "us-east-1"}, "BLOB_S3_REGION"},
			"key without a bucket":      {BlobConfig{BlobS3KMSKeyID: "alias/values"}, "BLOB_S3_KMS_KEY_ID"},
			"bucket as a URL":           {BlobConfig{BlobS3Bucket: "s3://values"}, "BLOB_S3_BUCKET"},
			"endpoint without scheme":   {BlobConfig{BlobS3Bucket: "values", BlobS3Endpoint: "s3.example:9000"}, "BLOB_S3_ENDPOINT"},
			"endpoint with a password": {
				BlobConfig{BlobS3Bucket: "values", BlobS3Endpoint: "https://key:hunter2@s3.example"},
				"BLOB_S3_ENDPOINT",
			},
			"endpoint with a query": {
				BlobConfig{BlobS3Bucket: "values", BlobS3Endpoint: "https://s3.example?token=hunter2"},
				"BLOB_S3_ENDPOINT",
			},
		} {
			err := validateBlobConfig(&Config{BlobConfig: tc.cfg})
			var configErr *domain.ConfigError
			require.ErrorAs(t, err, &configErr, name)
			assert.Equal(t, tc.field, configErr.Field, name)
			assert.NotContains(t, err.Error(), "hunter2", name)
		}
	})

	t.Run("SEC-040 KMS_REQUIRED covers object storage", func(t *testing.T) {
		for name, tc := range map[string]struct {
			bucket, key, field string
		}{
			"a bucket without a key": {bucket: "values", field: "BLOB_S3_KMS_KEY_ID"},
			"a blank key":            {bucket: "values", key: " ", field: "BLOB_S3_KMS_KEY_ID"},
			"a bucket with a key":    {bucket: "values", key: "alias/values"},
			"no object storage":      {},
		} {
			err := validateBlobConfig(&Config{
				KMSRequired:  true,
				BlobS3Bucket: tc.bucket, BlobS3KMSKeyID: tc.key,
			})
			if tc.field == "" {
				require.NoError(t, err, name)
				continue
			}
			var configErr *domain.ConfigError
			require.ErrorAs(t, err, &configErr, name)
			assert.Equal(t, tc.field, configErr.Field, name)
		}
	})
}
