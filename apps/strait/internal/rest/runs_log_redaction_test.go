package rest

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureRunsLogs routes the default logger into a buffer for one test. The
// test must not run in parallel because the default logger is process-wide.
func captureRunsLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	sink := &lockedBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(sink, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return sink
}

//nolint:paralleltest // swaps the process default logger.
func TestRunsSensitiveFieldsStayOutOfLogsAndErrors(t *testing.T) {
	const (
		rawKey     = "idem-raw-key-5c1f0d9e"
		payloadTag = "payload-secret-7b3a91"
	)

	t.Run("RUNS-287 the idempotency key reaches logs only as a hash", func(t *testing.T) {
		logs := captureRunsLogs(t)
		existing := &domain.JobRun{ID: "run-existing", JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateQueued, IdempotencyKey: rawKey}
		h := newRunsTriggerHarness(t, runsTriggerOptions{
			existingKey: func(key string) *domain.JobRun {
				if key == rawKey {
					return existing
				}
				return nil
			},
		})

		fresh := h.trigger(`{"payload":{"a":1}}`, "X-Idempotency-Key", rawKey+"-new")
		require.Equal(t, http.StatusCreated, fresh.Code, fresh.Body.String())
		hit := h.trigger(`{"payload":{"a":1}}`, "X-Idempotency-Key", rawKey)
		require.Equal(t, http.StatusOK, hit.Code, hit.Body.String())

		bulk := httptest.NewRecorder()
		bulkReq := authedRequest(http.MethodPost, "/v2/jobs/job-1/bulk-trigger",
			`{"items":[{"payload":{"n":1},"idempotency_key":"`+rawKey+`-bulk"}]}`)
		h.srv.ServeHTTP(bulk, bulkReq)

		out := logs.String()
		assert.NotContains(t, out, rawKey, "the raw key is never logged")
		assert.Contains(t, out, hashIdempotencyKey(rawKey), "the hash of the key is logged instead")
	})

	t.Run("RUNS-286 payloads and results stay out of logs and error bodies", func(t *testing.T) {
		logs := captureRunsLogs(t)
		h := newRunsTriggerHarness(t, runsTriggerOptions{})

		ok := h.trigger(`{"payload":{"secret":"` + payloadTag + `"}}`)
		require.Equal(t, http.StatusCreated, ok.Code, ok.Body.String())

		badTTL := h.trigger(`{"payload":{"secret":"` + payloadTag + `"},"ttl_secs":-5}`)
		require.GreaterOrEqual(t, badTTL.Code, http.StatusBadRequest)
		assert.NotContains(t, badTTL.Body.String(), payloadTag, "an error body does not echo the payload")

		truncated := h.trigger(`{"payload":{"secret":"` + payloadTag + `"`)
		require.GreaterOrEqual(t, truncated.Code, http.StatusBadRequest)
		assert.NotContains(t, truncated.Body.String(), payloadTag)

		dry := h.trigger(`{"payload":{"secret":"` + payloadTag + `"},"dry_run":true}`)
		require.Less(t, dry.Code, http.StatusInternalServerError)

		assert.NotContains(t, logs.String(), payloadTag, "no log line carries the payload")
	})
}
