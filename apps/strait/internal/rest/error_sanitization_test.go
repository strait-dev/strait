package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriteTypedError_SanitizesRawError_REST083(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		err      error
		leaked   string
		wantCode int
	}{
		{
			name:     "SQL error not leaked",
			err:      errors.New("pq: relation \"users\" does not exist"),
			leaked:   "pq: relation",
			wantCode: http.StatusInternalServerError,
		},
		{
			name:     "file path not leaked",
			err:      errors.New("open /var/data/secrets.json: no such file or directory"),
			leaked:   "/var/data",
			wantCode: http.StatusInternalServerError,
		},
		{
			name:     "connection string not leaked",
			err:      errors.New("dial tcp 10.0.0.5:5432: connection refused"),
			leaked:   "10.0.0.5",
			wantCode: http.StatusInternalServerError,
		},
		{
			name:     "stack trace not leaked",
			err:      errors.New("goroutine 42 [running]:\nmain.handler(0xc0001a2000)"),
			leaked:   "goroutine",
			wantCode: http.StatusInternalServerError,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", nil)

			writeTypedError(w, r, tc.err)
			assert.Equal(t, tc.wantCode,
				w.Code)

			body := w.Body.String()
			assert.NotContains(t, body, tc.leaked)
			assert.Contains(t, body, "internal server error")
		})
	}
}

func TestWriteTypedError_PreservesKnownErrorTypes_REST084(t *testing.T) {
	t.Parallel()

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", nil)

	apiErr := &typedAPIError{
		status: http.StatusBadRequest,
		apiError: APIError{
			Code:    "VALIDATION_ERROR",
			Message: "name is required",
		},
	}

	writeTypedError(w, r, apiErr)
	assert.Equal(t, http.StatusBadRequest,

		w.Code,
	)

	var resp struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	assert.Equal(t, "name is required",
		resp.
			Error.
			Message)
}

func TestWriteTypedError_WrappedError_NoLeak(t *testing.T) {
	t.Parallel()

	inner := errors.New("FATAL: password authentication failed for user \"admin\"")
	wrapped := fmt.Errorf("database query failed: %w", inner)

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", nil)

	writeTypedError(w, r, wrapped)

	body := w.Body.String()
	assert.NotContains(t, body, "password")
	assert.NotContains(t, body, "admin")
}

func TestWriteTypedError_Huma5xxDoesNotLeakMessage(t *testing.T) {
	t.Parallel()

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", nil)

	writeTypedError(w, r, huma.Error500InternalServerError("failed to retry pipeline run: pq: relation pipeline_runs missing"))
	require.Equal(t, http.StatusInternalServerError,

		w.Code)

	body := w.Body.String()
	require.False(t, strings.Contains(body,
		"pipeline_runs",
	) ||
		strings.Contains(body,
			"pq:") ||
		strings.Contains(body, "failed to retry"))
	require.Contains(t, body, "internal server error")
}

func TestWriteTypedError_Huma4xxKeepsPublicMessage(t *testing.T) {
	t.Parallel()

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", nil)

	writeTypedError(w, r, huma.Error404NotFound("job not found"))
	require.Equal(t, http.StatusNotFound,

		w.Code)
	require.Contains(t, w.Body.
		String(), "job not found")
}

// plainErrorAnswer is the body writeTypedError writes for an error that carries
// no answer of its own: the same for every such error, so that none of its text
// reaches the client.
func plainErrorAnswer(tb testing.TB, ctx context.Context, err error) (status int, body string) {
	tb.Helper()
	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/fuzz", bytes.NewReader(nil))
	writeTypedError(w, r, err)
	return w.Code, w.Body.String()
}

// A short message is found in any body by chance, as "a" is in "an": the body
// is compared whole with the one for a fixed error instead.
func TestWriteTypedError_EveryPlainErrorGetsOneAnswer_TOOL183(t *testing.T) {
	t.Parallel()
	_, want := plainErrorAnswer(t, t.Context(), errors.New("a fixed failure"))
	require.NotEmpty(t, want)
	for _, msg := range []string{"a", "e", "internal", "", "pq: relation \"users\" does not exist"} {
		code, body := plainErrorAnswer(t, t.Context(), errors.New(msg))
		assert.Equal(t, http.StatusInternalServerError, code, msg)
		assert.Equal(t, want, body, msg)
	}
}

func FuzzWriteTypedError_REST085(f *testing.F) {
	f.Add("simple error")
	f.Add("pq: relation \"users\" does not exist")
	f.Add("open /etc/passwd: permission denied")
	f.Add("dial tcp 192.168.1.1:5432: connection refused")
	f.Add("goroutine 1 [running]:\nmain.main()")
	f.Add("password=hunter2&token=abc123")
	f.Add("")
	f.Add("a")
	f.Add(strings.Repeat("x", 10000))
	_, want := plainErrorAnswer(f, f.Context(), errors.New("a fixed failure"))

	f.Fuzz(func(t *testing.T, errMsg string) {
		code, body := plainErrorAnswer(t, t.Context(), errors.New(errMsg))
		assert.Equal(t, http.StatusInternalServerError, code)
		assert.Equal(t, want, body, "the answer to a plain error depends on its text")
	})
}
