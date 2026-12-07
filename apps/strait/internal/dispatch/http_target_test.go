package dispatch

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// callBody calls an endpoint that answers 200 with body.
func callBody(t *testing.T, body string, opts Options) (Result, error) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return Call(context.Background(), testHTTPTarget(srv.Client(), srv.URL), []byte(`{}`), opts)
}

// jsonStringOf returns a JSON string value exactly size bytes long.
func jsonStringOf(size int) string {
	return `"` + strings.Repeat("a", size-2) + `"`
}

func TestHTTPTargetResponseLimit(t *testing.T) {
	t.Parallel()

	t.Run("DISP-089 a body exactly at the limit is returned complete", func(t *testing.T) {
		t.Parallel()
		body := jsonStringOf(1_048_576)

		result, err := callBody(t, body, testOptions())

		require.NoError(t, err)
		assert.Len(t, result.Output, 1_048_576)
		assert.Equal(t, body, string(result.Output))
	})

	t.Run("DISP-090 one byte over the limit fails the call and returns nothing", func(t *testing.T) {
		t.Parallel()
		result, err := callBody(t, jsonStringOf(1_048_577), testOptions())

		require.ErrorIs(t, err, ErrResponseTooLarge)
		rejected := requireRejected(t, err)
		assert.Equal(t, http.StatusOK, rejected.Status)
		assert.False(t, rejected.Retryable())
		assert.Empty(t, result.Output)
	})
}

func TestHTTPTargetResultSchema(t *testing.T) {
	t.Parallel()

	schema := json.RawMessage(`{"type":"object","required":["total"],"properties":{"total":{"type":"integer"}}}`)

	t.Run("DISP-118 a 200 whose body the schema rejects is a bad result and is not returned", func(t *testing.T) {
		t.Parallel()
		opts := testOptions()
		opts.ResultSchema = schema

		result, err := callBody(t, `{"total":"body-value"}`, opts)

		require.ErrorIs(t, err, ErrBadResult)
		assert.Empty(t, result.Output)
		assert.Equal(t, http.StatusOK, result.StatusCode)
	})

	t.Run("DISP-118 a body the schema accepts is returned", func(t *testing.T) {
		t.Parallel()
		opts := testOptions()
		opts.ResultSchema = schema

		result, err := callBody(t, `{"total":3}`, opts)

		require.NoError(t, err)
		assert.JSONEq(t, `{"total":3}`, string(result.Output))
	})

	t.Run("DISP-118 an empty body has no result to check", func(t *testing.T) {
		t.Parallel()
		opts := testOptions()
		opts.ResultSchema = schema

		result, err := callBody(t, "", opts)

		require.NoError(t, err)
		assert.Empty(t, result.Output)
	})
}
