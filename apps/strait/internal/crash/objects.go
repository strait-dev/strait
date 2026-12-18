//go:build crash

package crash

import (
	"bytes"
	"crypto/md5" //nolint:gosec // the ETag of S3 is the MD5 of the object; nothing is secured with it
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// ObjectStore is a bucket that speaks as much of the S3 protocol as the value store of strait uses: put, get and
// delete of one object, path style. It checks no signature. A stack whose processes get ObjectStore.Env stores
// large values there, so a test can kill a process between the write of a value and the row that refers to it.
type ObjectStore struct {
	server *httptest.Server
	bucket string

	mu      sync.Mutex
	objects map[string][]byte
	puts    int
}

// StartObjectStore serves an empty bucket until the test ends.
func StartObjectStore(tb testing.TB) *ObjectStore {
	tb.Helper()
	o := &ObjectStore{bucket: "values", objects: map[string][]byte{}}
	o.server = httptest.NewServer(http.HandlerFunc(o.serve))
	tb.Cleanup(o.server.Close)
	return o
}

// Env is the configuration of a strait process that stores large values in the bucket.
func (o *ObjectStore) Env() map[string]string {
	return map[string]string{
		"BLOB_S3_BUCKET": o.bucket, "BLOB_S3_ENDPOINT": o.server.URL, "BLOB_S3_REGION": "us-east-1",
		"AWS_ACCESS_KEY_ID": "crash", "AWS_SECRET_ACCESS_KEY": "crash-secret",
	}
}

// Puts is how many objects were written.
func (o *ObjectStore) Puts() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.puts
}

// Object returns the bytes under key, or nil when there is no such object.
func (o *ObjectStore) Object(key string) []byte {
	o.mu.Lock()
	defer o.mu.Unlock()
	return bytes.Clone(o.objects[key])
}

func (o *ObjectStore) serve(w http.ResponseWriter, r *http.Request) {
	key, ok := strings.CutPrefix(r.URL.Path, "/"+o.bucket+"/")
	if !ok || key == "" {
		http.Error(w, "no such bucket", http.StatusNotFound)
		return
	}
	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sum := md5.Sum(body) //nolint:gosec // the ETag of S3
		o.mu.Lock()
		o.objects[key] = body
		o.puts++
		o.mu.Unlock()
		w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		o.mu.Lock()
		body, found := o.objects[key]
		o.mu.Unlock()
		if !found {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>no such key</Message></Error>`)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(body)
	case http.MethodDelete:
		o.mu.Lock()
		delete(o.objects, key)
		o.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "not supported", http.StatusMethodNotAllowed)
	}
}
