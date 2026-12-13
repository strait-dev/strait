package store_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/store/blobfake"
	"strait/internal/testutil"
)

const bigValueBucket = "strait-values"

// bigValueHarness runs the real S3 adapter over the in-process S3 fake.
func bigValueHarness(t *testing.T) (*store.BigValues, *blobfake.S3) {
	t.Helper()
	fake := blobfake.New()
	blobs, err := store.NewS3BlobStore(fake, store.BlobS3Options{Bucket: bigValueBucket})
	require.NoError(t, err)
	return store.NewBigValues(blobs), fake
}

func bigValueScope(label string) store.BigValueScope {
	return store.BigValueScope{ProjectID: testutil.ID(label), RetentionDays: 30}
}

// bigValueJSON returns a JSON string of exactly size bytes.
func bigValueJSON(size int) []byte {
	return []byte(`"` + strings.Repeat("a", size-2) + `"`)
}

func TestBigValuePlacement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("DB-080 a value at the inline limit stays in the row", func(t *testing.T) {
		t.Parallel()
		values, fake := bigValueHarness(t)
		value := bigValueJSON(domain.InlineValueLimit)

		placed, err := values.Put(ctx, bigValueScope("inline"), value)
		require.NoError(t, err)
		assert.Nil(t, placed.Ref)
		assert.Equal(t, value, placed.Inline)
		assert.Empty(t, fake.Names())

		got, err := values.Get(ctx, testutil.ID("inline"), placed)
		require.NoError(t, err)
		assert.Equal(t, value, got)
	})

	t.Run("DB-080 one byte over the limit is uploaded with its retention tag", func(t *testing.T) {
		t.Parallel()
		values, fake := bigValueHarness(t)
		value := bigValueJSON(domain.InlineValueLimit + 1)
		scope := bigValueScope("referenced")

		placed, err := values.Put(ctx, scope, value)
		require.NoError(t, err)
		require.NotNil(t, placed.Ref)
		assert.Nil(t, placed.Inline)
		assert.True(t, strings.HasPrefix(placed.Ref.Key, "values/"+scope.ProjectID+"/"), placed.Ref.Key)
		assert.Equal(t, int64(len(value)), placed.Ref.Size)
		sum := sha256.Sum256(value)
		assert.Equal(t, hex.EncodeToString(sum[:]), placed.Ref.SHA256)

		object, ok := fake.Object(bigValueBucket, placed.Ref.Key)
		require.True(t, ok)
		assert.Equal(t, value, object.Data)
		assert.Equal(t, "retention=30", object.Tagging)
		assert.Empty(t, object.SSE, "no KMS key leaves encryption to the bucket")

		got, err := values.Get(ctx, scope.ProjectID, placed)
		require.NoError(t, err)
		assert.Equal(t, value, got)
	})

	t.Run("DB-080 two puts of the same bytes make two objects", func(t *testing.T) {
		t.Parallel()
		values, fake := bigValueHarness(t)
		value := bigValueJSON(domain.InlineValueLimit + 1)
		scope := bigValueScope("twice")

		first, err := values.Put(ctx, scope, value)
		require.NoError(t, err)
		second, err := values.Put(ctx, scope, value)
		require.NoError(t, err)

		assert.NotEqual(t, first.Ref.Key, second.Ref.Key)
		assert.Len(t, fake.Names(), 2)
	})

	t.Run("DB-080 the hard cap is accepted and one byte over writes nothing", func(t *testing.T) {
		t.Parallel()
		values, fake := bigValueHarness(t)
		scope := bigValueScope("cap")

		placed, err := values.Put(ctx, scope, bigValueJSON(domain.MaxValueSize))
		require.NoError(t, err)
		got, err := values.Get(ctx, scope.ProjectID, placed)
		require.NoError(t, err)
		assert.Len(t, got, domain.MaxValueSize)

		placed, err = values.Put(ctx, scope, bigValueJSON(domain.MaxValueSize+1))
		var tooLarge *domain.PayloadTooLargeError
		require.ErrorAs(t, err, &tooLarge)
		assert.Zero(t, placed)
		assert.Len(t, fake.Names(), 1)
	})

	t.Run("DB-080 the KMS key encrypts the object", func(t *testing.T) {
		t.Parallel()
		fake := blobfake.New()
		blobs, err := store.NewS3BlobStore(fake, store.BlobS3Options{Bucket: bigValueBucket, KMSKeyID: "alias/values"})
		require.NoError(t, err)

		placed, err := store.NewBigValues(blobs).Put(ctx, bigValueScope("kms"), bigValueJSON(domain.InlineValueLimit+1))
		require.NoError(t, err)

		object, ok := fake.Object(bigValueBucket, placed.Ref.Key)
		require.True(t, ok)
		assert.Equal(t, "aws:kms", string(object.SSE))
		assert.Equal(t, "alias/values", object.KMSKeyID)
	})

	t.Run("DB-080 a scope without a project or a retention is refused", func(t *testing.T) {
		t.Parallel()
		values, fake := bigValueHarness(t)
		for name, scope := range map[string]store.BigValueScope{
			"no project":        {RetentionDays: 30},
			"path as project":   {ProjectID: "../" + testutil.ID("p"), RetentionDays: 30},
			"upper case uuid":   {ProjectID: strings.ToUpper(testutil.ID("p")), RetentionDays: 30},
			"no retention":      {ProjectID: testutil.ID("p")},
			"negative duration": {ProjectID: testutil.ID("p"), RetentionDays: -1},
		} {
			_, err := values.Put(ctx, scope, bigValueJSON(domain.InlineValueLimit+1))
			require.Error(t, err, name)
		}
		assert.Empty(t, fake.Names())
	})

	t.Run("DB-080 a reference is not readable for another project", func(t *testing.T) {
		t.Parallel()
		values, fake := bigValueHarness(t)
		owner := bigValueScope("owner")
		placed, err := values.Put(ctx, owner, bigValueJSON(domain.InlineValueLimit+1))
		require.NoError(t, err)
		// An outage would surface if the read reached object storage.
		fake.Fail(errors.New("storage must not be called"))

		other := testutil.ID("other")
		escaped := *placed.Ref
		escaped.Key = "values/" + other + "/../" + strings.TrimPrefix(placed.Ref.Key, "values/")
		for name, ref := range map[string]domain.ValueRef{"owner's key": *placed.Ref, "path escape": escaped} {
			got, getErr := values.Get(ctx, other, domain.StoredValue{Ref: &ref})
			assert.Nil(t, got, name)
			var unavailable *store.BigValueUnavailableError
			require.ErrorAs(t, getErr, &unavailable, name)
			require.ErrorIs(t, getErr, store.ErrBlobNotFound, name)
		}
	})

	t.Run("DB-080 without object storage only inline values work", func(t *testing.T) {
		t.Parallel()
		values := store.NewBigValues(nil)
		scope := bigValueScope("unconfigured")

		placed, err := values.Put(ctx, scope, []byte(`{"a":1}`))
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":1}`, string(placed.Inline))

		placed, err = values.Put(ctx, scope, bigValueJSON(domain.InlineValueLimit+1))
		require.ErrorIs(t, err, store.ErrBlobStoreNotConfigured)
		assert.Zero(t, placed)

		configured, _ := bigValueHarness(t)
		written, err := configured.Put(ctx, scope, bigValueJSON(domain.InlineValueLimit+1))
		require.NoError(t, err)
		_, err = values.Get(ctx, scope.ProjectID, written)
		var unavailable *store.BigValueUnavailableError
		require.ErrorAs(t, err, &unavailable)
		require.ErrorIs(t, err, store.ErrBlobStoreNotConfigured)
	})

	t.Run("DB-081 a failed upload returns no reference to write", func(t *testing.T) {
		t.Parallel()
		values, fake := bigValueHarness(t)
		outage := errors.New("storage down")
		fake.Fail(outage)

		placed, err := values.Put(ctx, bigValueScope("failed"), bigValueJSON(domain.InlineValueLimit+1))
		require.ErrorIs(t, err, outage)
		assert.Zero(t, placed)
		assert.Empty(t, fake.Names())
	})
}

func TestDB082_BigValueReadFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	value := bigValueJSON(domain.InlineValueLimit + 1)
	changed := bytes.Clone(value)
	changed[1] = 'b'

	for name, tc := range map[string]struct {
		object  []byte
		problem store.BigValueProblem
	}{
		"DB-082 same size, other bytes": {object: changed, problem: store.BigValueHashMismatch},
		"DB-082 truncated object":       {object: value[:len(value)-1], problem: store.BigValueSizeMismatch},
		"DB-082 longer object":          {object: append(bytes.Clone(value), 'x'), problem: store.BigValueSizeMismatch},
		"DB-082 empty object":           {object: []byte{}, problem: store.BigValueSizeMismatch},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			values, fake := bigValueHarness(t)
			scope := bigValueScope(name)
			placed, err := values.Put(ctx, scope, value)
			require.NoError(t, err)
			fake.Replace(bigValueBucket, placed.Ref.Key, tc.object)

			got, err := values.Get(ctx, scope.ProjectID, placed)
			assert.Nil(t, got)
			var integrity *store.BigValueIntegrityError
			require.ErrorAs(t, err, &integrity)
			assert.Equal(t, tc.problem, integrity.Problem)
			assert.Equal(t, placed.Ref.Key, integrity.Key)
		})
	}

	t.Run("DB-082 a missing object", func(t *testing.T) {
		t.Parallel()
		values, fake := bigValueHarness(t)
		scope := bigValueScope("missing")
		placed, err := values.Put(ctx, scope, value)
		require.NoError(t, err)
		fake.Remove(bigValueBucket, placed.Ref.Key)

		got, err := values.Get(ctx, scope.ProjectID, placed)
		assert.Nil(t, got)
		var unavailable *store.BigValueUnavailableError
		require.ErrorAs(t, err, &unavailable)
		require.ErrorIs(t, err, store.ErrBlobNotFound)
	})

	t.Run("DB-082 an outage is unavailable and not reported as missing", func(t *testing.T) {
		t.Parallel()
		values, fake := bigValueHarness(t)
		scope := bigValueScope("outage")
		placed, err := values.Put(ctx, scope, value)
		require.NoError(t, err)
		outage := errors.New("storage down")
		fake.Fail(outage)

		_, err = values.Get(ctx, scope.ProjectID, placed)
		var unavailable *store.BigValueUnavailableError
		require.ErrorAs(t, err, &unavailable)
		require.ErrorIs(t, err, outage)
		assert.NotErrorIs(t, err, store.ErrBlobNotFound)
	})

	t.Run("DB-082 a body that breaks off gives no partial value", func(t *testing.T) {
		t.Parallel()
		broken := errors.New("connection reset")
		values := store.NewBigValues(bigValueBrokenStore{err: broken})
		scope := bigValueScope("broken")
		placed, err := values.Put(ctx, scope, value)
		require.NoError(t, err)

		got, err := values.Get(ctx, scope.ProjectID, placed)
		assert.Nil(t, got)
		var unavailable *store.BigValueUnavailableError
		require.ErrorAs(t, err, &unavailable)
		require.ErrorIs(t, err, broken)
	})

	t.Run("DB-082 a reference with an impossible size", func(t *testing.T) {
		t.Parallel()
		values, _ := bigValueHarness(t)
		scope := bigValueScope("impossible")
		placed, err := values.Put(ctx, scope, value)
		require.NoError(t, err)

		for _, size := range []int64{-1, domain.MaxValueSize + 1} {
			ref := *placed.Ref
			ref.Size = size
			got, getErr := values.Get(ctx, scope.ProjectID, domain.StoredValue{Ref: &ref})
			assert.Nil(t, got)
			var integrity *store.BigValueIntegrityError
			require.ErrorAs(t, getErr, &integrity)
			assert.Equal(t, store.BigValueBadReference, integrity.Problem)
		}
	})
}

// bigValueBrokenStore accepts every upload and fails halfway through a read.
type bigValueBrokenStore struct{ err error }

func (bigValueBrokenStore) PutBlob(context.Context, string, []byte, int) error { return nil }

func (s bigValueBrokenStore) OpenBlob(context.Context, string) (io.ReadCloser, error) {
	return io.NopCloser(io.MultiReader(strings.NewReader(`"aaaa`), iotest.ErrReader(s.err))), nil
}

// TestBigValueS3Wire checks the requests the real SDK client sends to a
// compatible store, and how its error answers are read.
func TestBigValueS3Wire(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", "/dev/null")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	ctx := context.Background()

	var mu sync.Mutex
	var puts []*http.Request
	objects := map[string][]byte{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			puts = append(puts, r.Clone(context.WithoutCancel(r.Context())))
			objects[r.URL.Path] = body
		case strings.HasPrefix(r.URL.Path, "/absent-bucket/"):
			bigValueS3Error(w, "NoSuchBucket")
		default:
			body, ok := objects[r.URL.Path]
			if !ok {
				bigValueS3Error(w, "NoSuchKey")
				return
			}
			_, _ = w.Write(body)
		}
	}))
	t.Cleanup(server.Close)

	open := func(t *testing.T, bucket string) *store.S3BlobStore {
		t.Helper()
		opts := store.BlobS3Options{Bucket: bucket, Endpoint: server.URL, Region: "us-east-1"}
		client, err := store.NewBlobS3Client(ctx, opts)
		require.NoError(t, err)
		blobs, err := store.NewS3BlobStore(client, opts)
		require.NoError(t, err)
		return blobs
	}

	t.Run("DB-080 the upload is path style, tagged, and read back unchanged", func(t *testing.T) { //nolint:paralleltest // The parent sets environment variables.
		blobs := open(t, bigValueBucket)
		values := store.NewBigValues(blobs)
		scope := bigValueScope("wire")
		value := bigValueJSON(domain.InlineValueLimit + 1)

		placed, err := values.Put(ctx, scope, value)
		require.NoError(t, err)
		mu.Lock()
		require.Len(t, puts, 1)
		assert.Equal(t, "/"+bigValueBucket+"/"+placed.Ref.Key, puts[0].URL.Path)
		assert.Equal(t, "retention=30", puts[0].Header.Get("X-Amz-Tagging"))
		mu.Unlock()

		got, err := values.Get(ctx, scope.ProjectID, placed)
		require.NoError(t, err)
		assert.Equal(t, value, got)
	})

	t.Run("DB-082 a missing key is not found and a missing bucket is not", func(t *testing.T) { //nolint:paralleltest // The parent sets environment variables.
		_, err := open(t, bigValueBucket).OpenBlob(ctx, "values/absent")
		require.ErrorIs(t, err, store.ErrBlobNotFound)

		_, err = open(t, "absent-bucket").OpenBlob(ctx, "values/absent")
		require.Error(t, err)
		assert.NotErrorIs(t, err, store.ErrBlobNotFound)
	})
}

func bigValueS3Error(w http.ResponseWriter, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusNotFound)
	_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>`+code+`</Code><Message>no</Message></Error>`)
}
