// Package blobfake is an in-process stand-in for the S3 calls the blob store
// makes. Tests run the real S3 adapter over it and then remove, change, or
// inspect the objects it holds.
package blobfake

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// Object is one stored object.
type Object struct {
	Data []byte
	// Tagging is the tag set as sent, URL query encoded.
	Tagging  string
	SSE      s3types.ServerSideEncryption
	KMSKeyID string
}

// S3 holds objects in memory. It is safe for concurrent use.
type S3 struct {
	mu      sync.Mutex
	objects map[string]Object
	err     error
	refuse  map[string]error
}

// New returns an empty store.
func New() *S3 {
	return &S3{objects: map[string]Object{}, refuse: map[string]error{}}
}

// Fail makes every following call return err. A nil err ends the failure.
func (f *S3) Fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// PutObject stores a copy of the body.
func (f *S3) PutObject(ctx context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, fmt.Errorf("blobfake: read body: %w", err)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	f.objects[objectName(aws.ToString(in.Bucket), aws.ToString(in.Key))] = Object{
		Data:     data,
		Tagging:  aws.ToString(in.Tagging),
		SSE:      in.ServerSideEncryption,
		KMSKeyID: aws.ToString(in.SSEKMSKeyId),
	}
	return &s3.PutObjectOutput{}, nil
}

// GetObject returns a copy of the object, or NoSuchKey.
func (f *S3) GetObject(ctx context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	object, ok := f.objects[objectName(aws.ToString(in.Bucket), aws.ToString(in.Key))]
	if !ok {
		return nil, &s3types.NoSuchKey{}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(bytes.Clone(object.Data)))}, nil
}

// DeleteObject removes the object. It succeeds when there is none.
func (f *S3) DeleteObject(ctx context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	if err := f.refuse[aws.ToString(in.Key)]; err != nil {
		return nil, err
	}
	delete(f.objects, objectName(aws.ToString(in.Bucket), aws.ToString(in.Key)))
	return &s3.DeleteObjectOutput{}, nil
}

// RefuseDelete makes the deletes of key return err. A nil err ends it.
func (f *S3) RefuseDelete(key string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refuse[key] = err
}

// Object returns a copy of an object and whether it exists.
func (f *S3) Object(bucket, key string) (Object, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	object, ok := f.objects[objectName(bucket, key)]
	object.Data = bytes.Clone(object.Data)
	return object, ok
}

// Names returns "bucket/key" of every object, sorted.
func (f *S3) Names() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.objects))
}

// Remove deletes an object, as a lifecycle rule would.
func (f *S3) Remove(bucket, key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.objects, objectName(bucket, key))
}

// Replace changes the bytes of an object and keeps its tags.
func (f *S3) Replace(bucket, key string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := objectName(bucket, key)
	object := f.objects[name]
	object.Data = bytes.Clone(data)
	f.objects[name] = object
}

func objectName(bucket, key string) string { return bucket + "/" + key }
