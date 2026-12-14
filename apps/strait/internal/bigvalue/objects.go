package bigvalue

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"

	"strait/internal/domain"
	"strait/internal/store"
)

// Objects is the object storage the values live in.
type Objects interface {
	// Put stores body under ref.Key. body ends with an error, before its last
	// byte, when it is not the value ref describes, and then nothing may be
	// stored. It returns nil only once the object is durable.
	Put(ctx context.Context, ref domain.ValueRef, body io.Reader) error
	// Open returns the bytes under key, or an error that wraps
	// store.ErrBlobNotFound when there is no object. The caller closes the reader.
	Open(ctx context.Context, key string) (io.ReadCloser, error)
	// Delete removes the object. It succeeds when there is none.
	Delete(ctx context.Context, key string) error
}

// S3API is the part of the AWS S3 client the adapter calls.
type S3API interface {
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(ctx context.Context, in *s3.DeleteObjectInput, opts ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

var (
	_ S3API   = (*s3.Client)(nil)
	_ Objects = (*S3Objects)(nil)

	errNoBucket = errors.New("object storage needs a bucket")
	errNoRegion = errors.New("object storage needs a region; set BLOB_S3_REGION or AWS_REGION")
)

// S3Options locates the bucket.
type S3Options struct {
	Bucket string
	// Endpoint is the URL of an S3-compatible store. Empty means AWS S3.
	Endpoint string
	// Region overrides the region of the AWS configuration chain.
	Region string
	// KMSKeyID, when set, has S3 encrypt each object with this KMS key. Empty
	// leaves encryption to the bucket's default.
	KMSKeyID string
}

// NewS3Client builds an S3 client with credentials from the standard AWS
// configuration chain (environment, shared config, task or instance role).
func NewS3Client(ctx context.Context, opts S3Options) (*s3.Client, error) {
	var load []func(*awsconfig.LoadOptions) error
	if opts.Region != "" {
		load = append(load, awsconfig.WithRegion(opts.Region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, load...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}
	if cfg.Region == "" {
		return nil, errNoRegion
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

// S3Objects keeps values in an S3 bucket, or in a store that speaks its protocol.
type S3Objects struct {
	client   S3API
	bucket   string
	kmsKeyID string
}

// NewS3Objects returns an adapter over client, normally NewS3Client with the same
// options.
func NewS3Objects(client S3API, opts S3Options) (*S3Objects, error) {
	if opts.Bucket == "" {
		return nil, errNoBucket
	}
	return &S3Objects{client: client, bucket: opts.Bucket, kmsKeyID: opts.KMSKeyID}, nil
}

// Put implements Objects. The bytes go out as they arrive. The request is signed
// over the declared hash, so S3 checks the same hash again on its side. The object
// has no tag and no expiry: only the sweep knows when nothing refers to it.
func (o *S3Objects) Put(ctx context.Context, ref domain.ValueRef, body io.Reader) error {
	in := &s3.PutObjectInput{
		Bucket:        aws.String(o.bucket),
		Key:           aws.String(ref.Key),
		Body:          body,
		ContentLength: aws.Int64(ref.Size),
	}
	if o.kmsKeyID != "" {
		in.ServerSideEncryption = s3types.ServerSideEncryptionAwsKms
		in.SSEKMSKeyId = aws.String(o.kmsKeyID)
	}
	if _, err := o.client.PutObject(ctx, in, streamOnce(ref.SHA256)); err != nil {
		return fmt.Errorf("s3 put %s: %w", ref.Key, err)
	}
	return nil
}

// streamOnce sends a body that cannot be read twice. Without the hash in place
// the SDK would read the whole body to sign it and then rewind it, and a retry
// would hide the real error behind the rewind that failed.
func streamOnce(sha string) func(*s3.Options) {
	return func(o *s3.Options) {
		o.RetryMaxAttempts = 1
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("BigValuePayloadHash", func(
				ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler,
			) (middleware.InitializeOutput, middleware.Metadata, error) {
				return next.HandleInitialize(v4.SetPayloadHash(ctx, sha), in)
			}), middleware.Before)
		})
	}
}

// Open implements Objects. Only a missing key is store.ErrBlobNotFound: a missing
// bucket or a refused request says nothing about the object. S3 answers
// AccessDenied for a missing key unless the caller may list the bucket.
func (o *S3Objects) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	out, err := o.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(o.bucket), Key: aws.String(key)})
	if err == nil {
		return out.Body, nil
	}
	if noSuchKey(err) {
		return nil, fmt.Errorf("s3 get %s: %w", key, store.ErrBlobNotFound)
	}
	return nil, fmt.Errorf("s3 get %s: %w", key, err)
}

// Delete implements Objects. A missing bucket is an error, not a missing object.
func (o *S3Objects) Delete(ctx context.Context, key string) error {
	_, err := o.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(o.bucket), Key: aws.String(key)})
	if err == nil || noSuchKey(err) {
		return nil
	}
	return fmt.Errorf("s3 delete %s: %w", key, err)
}

func noSuchKey(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchKey"
}
