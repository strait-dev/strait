package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// BlobRetentionTag is the object tag that lifecycle rules match on.
const BlobRetentionTag = "retention"

var (
	errBlobS3NoBucket = errors.New("s3 blob store needs a bucket")
	errBlobS3NoRegion = errors.New("s3 blob store needs a region; set BLOB_S3_REGION or AWS_REGION")
)

// BlobS3API is the part of the AWS S3 client the adapter calls.
type BlobS3API interface {
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

var _ BlobS3API = (*s3.Client)(nil)

// BlobS3Options locates the bucket.
type BlobS3Options struct {
	Bucket string
	// Endpoint is the URL of an S3-compatible store. Empty means AWS S3.
	Endpoint string
	// Region overrides the region of the AWS configuration chain.
	Region string
	// KMSKeyID, when set, has S3 encrypt each object with this KMS key. Empty
	// leaves encryption to the bucket's default.
	KMSKeyID string
}

// S3BlobStore keeps blobs in an S3 bucket.
type S3BlobStore struct {
	client   BlobS3API
	bucket   string
	kmsKeyID string
}

var _ BlobStore = (*S3BlobStore)(nil)

// NewBlobS3Client builds an S3 client with credentials from the standard AWS
// configuration chain (environment, shared config, task or instance role).
func NewBlobS3Client(ctx context.Context, opts BlobS3Options) (*s3.Client, error) {
	var load []func(*awsconfig.LoadOptions) error
	if opts.Region != "" {
		load = append(load, awsconfig.WithRegion(opts.Region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, load...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}
	if cfg.Region == "" {
		return nil, errBlobS3NoRegion
	}
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		if opts.Endpoint == "" {
			return
		}
		o.BaseEndpoint = aws.String(opts.Endpoint)
		// A bucket subdomain does not resolve on most self-hosted stores, and
		// not every compatible store accepts the SDK's default checksums.
		// Reads are verified against the SHA-256 in the row either way.
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	}), nil
}

// NewS3BlobStore returns an adapter over client.
func NewS3BlobStore(client BlobS3API, opts BlobS3Options) (*S3BlobStore, error) {
	if opts.Bucket == "" {
		return nil, errBlobS3NoBucket
	}
	return &S3BlobStore{client: client, bucket: opts.Bucket, kmsKeyID: opts.KMSKeyID}, nil
}

// PutBlob uploads data tagged retention=<retentionDays>.
func (s *S3BlobStore) PutBlob(ctx context.Context, key string, data []byte, retentionDays int) error {
	in := &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
		Tagging:       aws.String(BlobRetentionTag + "=" + strconv.Itoa(retentionDays)),
	}
	if s.kmsKeyID != "" {
		in.ServerSideEncryption = s3types.ServerSideEncryptionAwsKms
		in.SSEKMSKeyId = aws.String(s.kmsKeyID)
	}
	if _, err := s.client.PutObject(ctx, in); err != nil {
		return fmt.Errorf("s3 put %s: %w", key, err)
	}
	return nil
}

// OpenBlob returns the object's body. Only a missing key is ErrBlobNotFound: a
// missing bucket or a refused request says nothing about the object. S3 answers
// AccessDenied for a missing key unless the caller may list the bucket.
func (s *S3BlobStore) OpenBlob(ctx context.Context, key string) (io.ReadCloser, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchKey" {
			return nil, fmt.Errorf("s3 get %s: %w", key, ErrBlobNotFound)
		}
		return nil, fmt.Errorf("s3 get %s: %w", key, err)
	}
	return out.Body, nil
}
