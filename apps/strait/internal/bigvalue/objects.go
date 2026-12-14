package bigvalue

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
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
	// stored. It returns nil only once the object is durable. The object is
	// tagged retention=<retentionDays> when that is above zero.
	Put(ctx context.Context, ref domain.ValueRef, retentionDays int, body io.Reader) error
	// Open returns the bytes under key, or an error that wraps
	// store.ErrBlobNotFound when there is no object. The caller closes the reader.
	Open(ctx context.Context, key string) (io.ReadCloser, error)
	// Delete removes the object. It succeeds when there is none.
	Delete(ctx context.Context, key string) error
}

// S3API is the part of the AWS S3 client the adapter calls.
type S3API interface {
	store.BlobS3API
	DeleteObject(ctx context.Context, in *s3.DeleteObjectInput, opts ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

var (
	_ S3API   = (*s3.Client)(nil)
	_ Objects = (*S3Objects)(nil)
)

// S3Objects keeps values in an S3 bucket, or in a store that speaks its protocol.
type S3Objects struct {
	blobs    *store.S3BlobStore
	client   S3API
	bucket   string
	kmsKeyID string
}

// NewS3Objects returns an adapter over client, normally store.NewBlobS3Client
// with the same options.
func NewS3Objects(client S3API, opts store.BlobS3Options) (*S3Objects, error) {
	blobs, err := store.NewS3BlobStore(client, opts)
	if err != nil {
		return nil, fmt.Errorf("open bucket: %w", err)
	}
	return &S3Objects{blobs: blobs, client: client, bucket: opts.Bucket, kmsKeyID: opts.KMSKeyID}, nil
}

// Put implements Objects. The bytes go out as they arrive. The request is signed
// over the declared hash, so S3 checks the same hash again on its side.
func (o *S3Objects) Put(ctx context.Context, ref domain.ValueRef, retentionDays int, body io.Reader) error {
	in := &s3.PutObjectInput{
		Bucket:        aws.String(o.bucket),
		Key:           aws.String(ref.Key),
		Body:          body,
		ContentLength: aws.Int64(ref.Size),
	}
	if retentionDays > 0 {
		in.Tagging = aws.String(store.BlobRetentionTag + "=" + strconv.Itoa(retentionDays))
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

// Open implements Objects.
func (o *S3Objects) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	body, err := o.blobs.OpenBlob(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("open object: %w", err)
	}
	return body, nil
}

// Delete implements Objects. A missing bucket is an error, not a missing object.
func (o *S3Objects) Delete(ctx context.Context, key string) error {
	_, err := o.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(o.bucket), Key: aws.String(key)})
	if err == nil {
		return nil
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchKey" {
		return nil
	}
	return fmt.Errorf("s3 delete %s: %w", key, err)
}
