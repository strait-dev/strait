package rest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// memoryValues keeps values in memory, or fails every upload with err.
type memoryValues struct {
	noValues

	mu     sync.Mutex
	err    error
	values map[string][]byte
	owners map[string]store.ValueOwner
}

func (*memoryValues) Configured() bool { return true }

func (m *memoryValues) Put(_ context.Context, run store.ValueOwner, size int64, sha string, body io.Reader) (domain.ValueRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return domain.ValueRef{}, m.err
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return domain.ValueRef{}, err
	}
	if m.values == nil {
		m.values, m.owners = map[string][]byte{}, map[string]store.ValueOwner{}
	}
	ref := domain.ValueRef{Key: "values/" + strconv.Itoa(len(m.values)+1), Size: size, SHA256: sha}
	m.values[ref.Key], m.owners[ref.Key] = data, run
	return ref, nil
}

func (m *memoryValues) Save(ctx context.Context, run store.ValueOwner, data []byte) (domain.ValueRef, error) {
	sum := sha256.Sum256(data)
	return m.Put(ctx, run, int64(len(data)), hex.EncodeToString(sum[:]), bytes.NewReader(data))
}

func (m *memoryValues) Open(_ context.Context, reader store.ValueOwner, ref domain.ValueRef) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	data, ok := m.values[ref.Key]
	if !ok || m.owners[ref.Key] != reader {
		return nil, store.ErrBlobNotFound
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (m *memoryValues) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.values)
}

func payloadOf(size int) string {
	const frame = `{"blob":""}`
	return `{"blob":"` + strings.Repeat("a", size-len(frame)) + `"}`
}

func TestDownloadRunValues(t *testing.T) {
	t.Parallel()

	values := &memoryValues{}
	large := []byte(payloadOf(domain.InlineValueLimit + 1))
	ref, err := values.Save(t.Context(), store.RunValueOwner("proj-1", "run-1"), large)
	require.NoError(t, err)
	foreign, err := values.Save(t.Context(), store.RunValueOwner("proj-2", "run-9"), large)
	require.NoError(t, err)
	runs := map[string]*domain.JobRun{
		"run-1": {ID: "run-1", ProjectID: "proj-1", Status: domain.RunStateCompleted, Payload: json.RawMessage(`"<script>"`), ResultRef: &ref},
		"run-2": {ID: "run-2", ProjectID: "proj-1", Status: domain.RunStateCompleted, ResultRef: &foreign},
	}
	ms := &APIStoreMock{GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
		if run := runs[id]; run != nil {
			return run, nil
		}
		return nil, store.ErrRunNotFound
	}}
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  ms, Queue: &mockQueue{}, Values: values,
	})
	closeOnCleanup(t, srv)
	get := func(path, project string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, path, "", project))
		return w
	}

	for path, want := range map[string]string{"/v2/runs/run-1/result": string(large), "/v2/runs/run-1/payload": `"<script>"`} {
		w := get(path, "proj-1")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, want, w.Body.String())
		assert.Equal(t, strconv.Itoa(len(want)), w.Header().Get("Content-Length"))
		assert.Equal(t, "application/octet-stream", w.Header().Get("Content-Type"))
		assert.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"))
		assert.True(t, strings.HasPrefix(w.Header().Get("Content-Disposition"), "attachment; "))
		assert.Equal(t, "private, no-store", w.Header().Get("Cache-Control"))
	}
	for name, w := range map[string]*httptest.ResponseRecorder{
		"WFL-056 another project's run": get("/v2/runs/run-1/result", "proj-2"),
		"WFL-056 another run's value":   get("/v2/runs/run-2/result", "proj-1"),
		"WFL-056 no payload":            get("/v2/runs/run-2/payload", "proj-1"),
		"WFL-056 no run":                get("/v2/runs/run-3/payload", "proj-1"),
	} {
		assert.Equal(t, http.StatusNotFound, w.Code, name)
		assert.Empty(t, w.Header().Get("Content-Disposition"), name)
	}
}
