package bigvalue_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
)

const testBucket = "values"

func sha(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}

// s3Server speaks enough of the S3 protocol for the real SDK client.
type s3Server struct {
	mu      sync.Mutex
	objects map[string][]byte
	puts    []*http.Request
	// calls counts the requests for each path.
	calls map[string]int
	// discard drops what is uploaded and serves canned instead, so a benchmark
	// does not count the memory of the server.
	discard bool
	canned  []byte
	// failWith, when set, is the status of every answer.
	failWith int
	// missingBucket answers as S3 does when the bucket is gone.
	missingBucket bool
}

func (s *s3Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.calls == nil {
		s.calls = map[string]int{}
	}
	s.calls[r.URL.Path]++
	failWith := s.failWith
	s.mu.Unlock()
	if failWith != 0 {
		http.Error(w, "failed", failWith)
		return
	}
	if s.missingBucket {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `<Error><Code>NoSuchBucket</Code></Error>`)
		return
	}
	switch r.Method {
	case http.MethodPut:
		if s.discard {
			_, _ = io.Copy(io.Discard, r.Body)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.puts = append(s.puts, r.Clone(context.WithoutCancel(r.Context())))
		s.objects[r.URL.Path] = body
	case http.MethodDelete:
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.objects, r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	default:
		body := s.canned
		if !s.discard {
			s.mu.Lock()
			defer s.mu.Unlock()
			body = s.objects[r.URL.Path]
		}
		if body == nil {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = w.Write(body)
	}
}

func (s *s3Server) names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.objects))
}

// overHTTP returns the S3 adapter with the real SDK client, connected to server.
func overHTTP(tb testing.TB, server *s3Server) *bigvalue.S3Objects {
	tb.Helper()
	for name, value := range map[string]string{
		"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_SESSION_TOKEN": "",
		"AWS_PROFILE": "", "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
		"AWS_EC2_METADATA_DISABLED": "true",
	} {
		tb.Setenv(name, value)
	}
	listener := httptest.NewServer(server)
	tb.Cleanup(listener.Close)
	opts := bigvalue.S3Options{Bucket: testBucket, Endpoint: listener.URL, Region: "us-east-1"}
	client, err := bigvalue.NewS3Client(context.Background(), opts)
	require.NoError(tb, err)
	objects, err := bigvalue.NewS3Objects(client, opts)
	require.NoError(tb, err)
	return objects
}
