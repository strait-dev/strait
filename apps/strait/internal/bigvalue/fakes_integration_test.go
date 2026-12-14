//go:build integration

package bigvalue_test

import (
	"context"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"strait/internal/bigvalue"
	"strait/internal/store/blobfake"
)

// fakeS3 adds deletes to blobfake, and refuses them for chosen keys.
type fakeS3 struct {
	*blobfake.S3

	mu     sync.Mutex
	refuse map[string]error
}

func newFakeS3() *fakeS3 { return &fakeS3{S3: blobfake.New(), refuse: map[string]error{}} }

func (f *fakeS3) DeleteObject(ctx context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.refuse[aws.ToString(in.Key)]; err != nil {
		return nil, err
	}
	f.Remove(aws.ToString(in.Bucket), aws.ToString(in.Key))
	return &s3.DeleteObjectOutput{}, nil
}

func (f *fakeS3) refuseDelete(key string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refuse[key] = err
}

func declare(value []byte) bigvalue.Upload {
	return bigvalue.Upload{Size: int64(len(value)), SHA256: sha(value)}
}
