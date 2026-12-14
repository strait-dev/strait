package bigvalue_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// TestS3ObjectsWire checks what the real SDK client sends for a body it can read
// only once.
func TestS3ObjectsWire(t *testing.T) { //nolint:paralleltest // It sets environment variables.
	ctx := context.Background()
	server := &s3Server{objects: map[string][]byte{}}
	objects := overHTTP(t, server)
	value := bytes.Repeat([]byte("v"), 300*1024)
	ref := domain.ValueRef{Key: "values/p/one", Size: int64(len(value)), SHA256: sha(value)}
	stream := func(b []byte) io.Reader { return iotest.HalfReader(bytes.NewReader(b)) }

	require.NoError(t, objects.Put(ctx, ref, stream(value)))
	require.Len(t, server.puts, 1)
	put := server.puts[0]
	assert.Equal(t, "/"+testBucket+"/"+ref.Key, put.URL.Path)
	assert.Equal(t, ref.Size, put.ContentLength, "the length is declared, not chunked")
	assert.Equal(t, ref.SHA256, put.Header.Get("X-Amz-Content-Sha256"), "the signature covers the declared hash")
	assert.Empty(t, put.Header.Values("X-Amz-Tagging"), "a lifecycle rule has nothing to match")

	body, err := objects.Open(ctx, ref.Key)
	require.NoError(t, err)
	got, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	assert.True(t, bytes.Equal(value, got))

	require.NoError(t, objects.Delete(ctx, ref.Key))
	require.NoError(t, objects.Delete(ctx, ref.Key), "a second delete finds nothing and succeeds")
	_, err = objects.Open(ctx, ref.Key)
	require.ErrorIs(t, err, store.ErrBlobNotFound)

	// A body that stops early leaves no object and is sent once.
	short := ref
	short.Key = "values/p/three"
	require.Error(t, objects.Put(ctx, short, io.MultiReader(stream(value[:1000]), iotest.ErrReader(assert.AnError))))
	assert.NotContains(t, server.names(), "/"+testBucket+"/"+short.Key)

	server.mu.Lock()
	server.calls, server.failWith = 0, http.StatusServiceUnavailable
	server.mu.Unlock()
	err = objects.Put(ctx, short, stream(value))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "503", "the caller sees the answer of storage, not a failed rewind")
	assert.Equal(t, 1, server.calls)
}

// DB-082: only a missing key is a missing value. A missing bucket is a failure of
// the storage, which says nothing about the value.
func TestDB082_MissingBucketIsNotAMissingValue(t *testing.T) { //nolint:paralleltest // It sets environment variables.
	objects := overHTTP(t, &s3Server{objects: map[string][]byte{}, missingBucket: true})

	_, err := objects.Open(context.Background(), "values/p/one")
	require.Error(t, err)
	require.NotErrorIs(t, err, store.ErrBlobNotFound)
	require.Error(t, objects.Delete(context.Background(), "values/p/one"))
}
