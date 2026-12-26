package dispatch

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
)

func TestValueReferences(t *testing.T) {
	t.Parallel()
	ref := domain.ValueRef{Key: "values/owner/value", Size: domain.MaxValueSize, SHA256: strings.Repeat("ab", 32)}
	document, err := json.Marshal(ref)
	require.NoError(t, err)

	// endpoint answers with body, and passes on the one request it gets.
	endpoint := func(t *testing.T, contentType string, body []byte) (*HTTPTarget, *http.Request, *[]byte) {
		t.Helper()
		var sent []byte
		var request http.Request
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sent, _ = io.ReadAll(r.Body)
			request.Header = r.Header.Clone()
			w.Header().Set("Content-Type", contentType)
			_, _ = w.Write(body)
		}))
		t.Cleanup(srv.Close)
		return testHTTPTarget(srv.Client(), srv.URL), &request, &sent
	}

	t.Run("RUNS-006 a payload by reference is the body of the call, with its own content type", func(t *testing.T) {
		t.Parallel()
		target, request, sent := endpoint(t, "application/json", []byte(`1`))
		opts := testOptions()
		opts.PayloadRef = &ref

		result, err := Call(context.Background(), target, nil, opts)

		require.NoError(t, err)
		assert.Nil(t, result.OutputRef)
		assert.Equal(t, ValueRefContentType, request.Header.Get("Content-Type"))
		assert.JSONEq(t, string(document), string(*sent))
	})

	t.Run("WFL-048 an answer with the content type of a reference is one", func(t *testing.T) {
		t.Parallel()
		target, _, _ := endpoint(t, ValueRefContentType+"; charset=utf-8", document)
		opts := testOptions()
		opts.ResultSchema = json.RawMessage(`{"type":"array"}`)

		result, err := Call(context.Background(), target, nil, opts)

		require.NoError(t, err, "the schema is for the value, which the caller checks")
		assert.Equal(t, &ref, result.OutputRef)
		assert.Empty(t, result.Output)
	})

	t.Run("WFL-048 the same body as plain JSON is a result", func(t *testing.T) {
		t.Parallel()
		target, _, _ := endpoint(t, "application/json", document)

		result, err := Call(context.Background(), target, nil, testOptions())

		require.NoError(t, err)
		assert.Nil(t, result.OutputRef)
		assert.JSONEq(t, string(document), string(result.Output))
	})

	t.Run("WFL-052 a malformed reference is not a result", func(t *testing.T) {
		t.Parallel()
		for _, body := range []string{``, `{}`, `[]`, `{"key":"x","size":1,"sha256":"zz"}`, string(document) + `{}`} {
			target, _, _ := endpoint(t, ValueRefContentType, []byte(body))

			result, err := Call(context.Background(), target, nil, testOptions())

			require.ErrorIs(t, err, ErrBadReference, body)
			assert.Nil(t, result.OutputRef, body)
		}
	})

	t.Run("PROTO-020 a worker's reference is the output reference of the call", func(t *testing.T) {
		t.Parallel()
		plane := &scriptedWorkers{task: &workertask.Result{Status: workertask.StatusReference, Output: document}}

		result, err := Call(context.Background(), workerTargetFor(plane), nil, testOptions())

		require.NoError(t, err)
		assert.Equal(t, &ref, result.OutputRef)
		assert.Empty(t, result.Output)
	})
}
