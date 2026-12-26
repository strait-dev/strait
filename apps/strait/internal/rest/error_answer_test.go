package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
)

type logLine struct {
	Level     string `json:"level"`
	RequestID string `json:"request_id"`
	Error     string `json:"error"`
	Status    int    `json:"status"`
}

func logLines(t *testing.T, logs *lockedBuffer) []logLine {
	t.Helper()
	var lines []logLine
	for raw := range bytes.SplitSeq([]byte(logs.String()), []byte("\n")) {
		if len(raw) == 0 {
			continue
		}
		var line logLine
		require.NoError(t, json.Unmarshal(raw, &line), string(raw))
		lines = append(lines, line)
	}
	return lines
}

func writeErrorFor(t *testing.T, err error) (*httptest.ResponseRecorder, ErrorResponse) {
	t.Helper()
	ctx := context.WithValue(context.Background(), chimw.RequestIDKey, "req-1")
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/things", nil)
	w := httptest.NewRecorder()
	writeTypedError(w, r, err)
	var body ErrorResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body), w.Body.String())
	require.NotNil(t, body.Error)
	return w, body
}

//nolint:paralleltest // swaps the process default logger.
func TestRefusedRequestLogsItsCause(t *testing.T) {
	refused := &pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint", ConstraintName: "things_hidden_key"}

	for name, err := range map[string]error{
		"REST-240 a refusal behind a 500 is logged at warn": internalError("failed to create thing", refused),
		"REST-240 a bare refusal is logged at warn":         refused,
	} {
		t.Run(name, func(t *testing.T) {
			logs := captureRunsLogs(t)

			w, body := writeErrorFor(t, err)

			require.Equal(t, http.StatusConflict, w.Code)
			assert.NotContains(t, w.Body.String(), "constraint")
			assert.Equal(t, "req-1", body.RequestID)
			lines := logLines(t, logs)
			require.Len(t, lines, 1)
			assert.Equal(t, "WARN", lines[0].Level)
			assert.Equal(t, "req-1", lines[0].RequestID)
			assert.Contains(t, lines[0].Error, "violates unique constraint")
		})
	}

	t.Run("REST-240 a refusal the API chose is not logged", func(t *testing.T) {
		logs := captureRunsLogs(t)

		w, _ := writeErrorFor(t, huma.Error409Conflict("a thing with this name already exists"))

		require.Equal(t, http.StatusConflict, w.Code)
		assert.Empty(t, logLines(t, logs))
	})
}

//nolint:paralleltest // swaps the process default logger.
func TestConcurrentWriteConflictAsksForARetry(t *testing.T) {
	for name, code := range map[string]string{
		"REST-241 a deadlock victim":       "40P01",
		"REST-241 a serialization failure": "40001",
	} {
		t.Run(name, func(t *testing.T) {
			logs := captureRunsLogs(t)

			w, body := writeErrorFor(t, internalError("failed to create thing", &pgconn.PgError{Code: code, Message: "deadlock detected"}))

			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			assert.Equal(t, ErrorCodeServiceUnavailable, body.Error.Code)
			assert.Equal(t, concurrentWriteMessage, body.Error.Message)
			lines := logLines(t, logs)
			require.Len(t, lines, 1)
			assert.Equal(t, "ERROR", lines[0].Level)
		})
	}
}

func TestAccessErrorKeepsItsHeaders(t *testing.T) {
	t.Parallel()

	denial := &access.DeniedError{Kind: access.ErrLockedOut, Reason: "too many failures", RetryAfter: 30 * time.Second}
	for name, write := range map[string]func(w http.ResponseWriter, r *http.Request){
		"REST-242 a lockout written by a middleware": func(w http.ResponseWriter, r *http.Request) {
			respondAccessError(w, r, denial)
		},
		"REST-242 a lockout returned by a typed handler": func(w http.ResponseWriter, r *http.Request) {
			writeTypedError(w, r, accessError(denial))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := httptest.NewRecorder()

			write(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v2/things", nil))

			require.Equal(t, http.StatusTooManyRequests, w.Code)
			assert.Equal(t, "30", w.Header().Get("Retry-After"))
			assert.Equal(t, "too many failures", decodeAPIError(t, w).Message)
		})
	}
}

func TestRespondErrorAnswersTheStatusItIsGiven(t *testing.T) {
	t.Parallel()

	t.Run("REST-243 a wrapped 500 does not replace the status", func(t *testing.T) {
		t.Parallel()

		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v2/things", nil)

		respondError(w, r, http.StatusBadGateway, internalError("failed to reach upstream", errors.New("refused")))

		assert.Equal(t, http.StatusBadGateway, w.Code)
	})
}
