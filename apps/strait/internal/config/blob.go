package config

import (
	"net/url"
	"strings"

	"strait/internal/domain"
)

// BlobConfig locates the object storage that holds values too large for a
// database row. Credentials come from the standard AWS configuration chain, so
// no setting here is a secret.
type BlobConfig struct {
	// BlobS3Bucket enables object storage. Empty means none.
	BlobS3Bucket string `env:"BLOB_S3_BUCKET"`
	// BlobS3Endpoint is the URL of an S3-compatible store. Empty means AWS S3.
	BlobS3Endpoint string `env:"BLOB_S3_ENDPOINT"`
	// BlobS3Region overrides AWS_REGION for the bucket.
	BlobS3Region string `env:"BLOB_S3_REGION"`
	// BlobS3KMSKeyID has S3 encrypt each object with this KMS key. KMS_REQUIRED requires it.
	BlobS3KMSKeyID string `env:"BLOB_S3_KMS_KEY_ID" secret:"false"`
}

// validateNoBlobConfig refuses settings of a bucket that is not set.
func validateNoBlobConfig(cfg *Config) error {
	for _, setting := range []struct{ name, value string }{
		{envBlobS3Endpoint, cfg.BlobS3Endpoint},
		{"BLOB_S3_REGION", cfg.BlobS3Region},
		{envBlobS3KMSKeyID, cfg.BlobS3KMSKeyID},
	} {
		if setting.value != "" {
			return &domain.ConfigError{Field: setting.name, Message: "is set but BLOB_S3_BUCKET is empty"}
		}
	}
	return nil
}

// validateBlobConfig fails start on settings that cannot be used. Messages never
// repeat the endpoint, which an operator may have written a password into.
//
//nolint:cyclop,gocyclo // one check per setting, the first failure is reported
func validateBlobConfig(cfg *Config) error {
	if cfg.BlobS3Bucket == "" {
		return validateNoBlobConfig(cfg)
	}
	if cfg.KMSRequired && strings.TrimSpace(cfg.BlobS3KMSKeyID) == "" {
		return &domain.ConfigError{Field: envBlobS3KMSKeyID, Message: "is required with BLOB_S3_BUCKET when KMS_REQUIRED is true"}
	}
	if strings.ContainsAny(cfg.BlobS3Bucket, "/ \t\r\n") {
		return &domain.ConfigError{Field: "BLOB_S3_BUCKET", Message: "must be a bucket name, not a URL or a path"}
	}
	if cfg.BlobS3Endpoint == "" {
		return nil
	}
	u, err := url.Parse(cfg.BlobS3Endpoint)
	if err != nil || (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) || u.Host == "" {
		return &domain.ConfigError{Field: envBlobS3Endpoint, Message: "must be an http or https URL"}
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return &domain.ConfigError{
			Field:   envBlobS3Endpoint,
			Message: "must not carry credentials, a query, or a fragment; set credentials in the AWS variables",
		}
	}
	return nil
}
