package webhook

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

type trigCapturedRequest struct {
	timestamp string
	signature string
	body      string
}

func trigCaptureServer(t *testing.T, status int) (server *httptest.Server, requests func() []trigCapturedRequest) {
	t.Helper()
	var mu sync.Mutex
	var captured []trigCapturedRequest
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 4096)
		n, _ := r.Body.Read(buf)
		mu.Lock()
		captured = append(captured, trigCapturedRequest{
			timestamp: r.Header.Get("X-Strait-Timestamp"),
			signature: r.Header.Get("X-Strait-Signature"),
			body:      string(buf[:n]),
		})
		mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(ts.Close)
	return ts, func() []trigCapturedRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]trigCapturedRequest(nil), captured...)
	}
}

func TestEVT115_SignatureTimestampIsTheSendTime(t *testing.T) {
	t.Parallel()

	t.Run("EVT-115 the timestamp is the unix second of the attempt and is what the signature covers", func(t *testing.T) {
		t.Parallel()
		ts, requests := trigCaptureServer(t, http.StatusOK)
		const secret = "send-time-secret"
		store := &mockDeliveryStore{
			subURL:       ts.URL,
			getSecretsFn: func(context.Context, string) (string, string, *time.Time, error) { return secret, "", nil, nil },
		}
		d := trigNewDelivery(ts.URL, 5)
		d.SubscriptionID = "sub-1"

		before := time.Now().Unix()
		trigNewWorker(store).attemptDelivery(context.Background(), d)
		after := time.Now().Unix()

		got := requests()
		require.Len(t, got, 1)
		sent, err := strconv.ParseInt(got[0].timestamp, 10, 64)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, sent, before)
		assert.LessOrEqual(t, sent, after)
		assert.Equal(t, "v1="+ComputeTimestampedHMACSHA256(secret, got[0].timestamp, []byte(got[0].body)), got[0].signature,
			"the signed text is timestamp.body")
	})

	t.Run("EVT-115 an unsigned delivery still carries the send time", func(t *testing.T) {
		t.Parallel()
		ts, requests := trigCaptureServer(t, http.StatusOK)
		d := trigNewDelivery(ts.URL, 5)

		before := time.Now().Unix()
		trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)
		after := time.Now().Unix()

		got := requests()
		require.Len(t, got, 1)
		sent, err := strconv.ParseInt(got[0].timestamp, 10, 64)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, sent, before)
		assert.LessOrEqual(t, sent, after)
		assert.Empty(t, got[0].signature, "no secret means no signature header")
	})

	t.Run("EVT-115 a retry is stamped and signed at its own send time", func(t *testing.T) {
		t.Parallel()
		ts, requests := trigCaptureServer(t, http.StatusServiceUnavailable)
		const secret = "retry-secret"
		store := &mockDeliveryStore{
			subURL:       ts.URL,
			getSecretsFn: func(context.Context, string) (string, string, *time.Time, error) { return secret, "", nil, nil },
		}
		worker := trigNewWorker(store)
		d := trigNewDelivery(ts.URL, 5)
		d.SubscriptionID = "sub-1"

		worker.attemptDelivery(context.Background(), d)
		time.Sleep(1100 * time.Millisecond)
		due := time.Now().Add(-time.Second)
		d.NextRetryAt = &due
		d.Status = domain.WebhookStatusPending
		worker.attemptDelivery(context.Background(), d)

		got := requests()
		require.Len(t, got, 2)
		first, err := strconv.ParseInt(got[0].timestamp, 10, 64)
		require.NoError(t, err)
		second, err := strconv.ParseInt(got[1].timestamp, 10, 64)
		require.NoError(t, err)
		assert.Greater(t, second, first, "the retry carries a fresh timestamp")
		for _, r := range got {
			assert.Equal(t, "v1="+ComputeTimestampedHMACSHA256(secret, r.timestamp, []byte(r.body)), r.signature)
		}
	})
}
