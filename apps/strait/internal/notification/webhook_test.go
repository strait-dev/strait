package notification

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/httputil"
)

func newTestChannel(target, secret string) *domain.NotificationChannel {
	cfg, _ := json.Marshal(webhookConfig{URL: target, Secret: secret})
	return &domain.NotificationChannel{
		ID:          "ch-1",
		ChannelType: "webhook",
		Config:      cfg,
		Enabled:     true,
	}
}

func newTestDelivery(eventType string, payload json.RawMessage) *domain.NotificationDelivery {
	return &domain.NotificationDelivery{
		ID:        "del-1",
		EventType: eventType,
		Payload:   payload,
	}
}

func newMockClient(t *testing.T) (*http.Client, *httpmock.MockTransport) {
	t.Helper()
	transport := httpmock.NewMockTransport()
	client := &http.Client{Transport: transport}
	return client, transport
}

func TestWebhookSender_Success_EVT162(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	transport.RegisterResponder("POST", "https://example.com/hook",
		httpmock.NewStringResponder(200, "ok"))

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{"run_id":"r-1"}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
}

func TestWebhookSender_NonOKStatus(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	transport.RegisterResponder("POST", "https://example.com/hook",
		httpmock.NewStringResponder(500, "internal error"))

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.failed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
}

func TestWebhookSender_4xxStatus(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	transport.RegisterResponder("POST", "https://example.com/hook",
		httpmock.NewStringResponder(400, "bad request"))

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.failed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
}

func TestWebhookSender_NetworkError(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	transport.RegisterResponder("POST", "https://example.com/hook",
		httpmock.NewErrorResponder(http.ErrHandlerTimeout))

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.failed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
}

func TestWebhookSender_NetworkErrorRedactsSecretURL(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	rawURL := "https://user:password@example.com/hooks/token-123?api_key=secret-value"
	transport.RegisterResponder("POST", rawURL,
		httpmock.NewErrorResponder(&url.Error{
			Op:  "Post",
			URL: rawURL,
			Err: errors.New("dial tcp: connection refused"),
		}))

	sender := NewWebhookSender(client)
	ch := newTestChannel(rawURL, "")
	del := newTestDelivery("run.failed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)

	errText := err.Error()
	for _, leaked := range []string{"password", "token-123", "secret-value", "api_key"} {
		require.NotContains(t, errText, leaked)
	}
	require.Contains(t, errText, "connection refused")
}

func TestWebhookSender_HMACSignature_EVT159(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	secret := "my-webhook-secret"
	payload := json.RawMessage(`{"run_id":"r-1","status":"completed"}`)

	var capturedSig string
	var capturedStraitSig string
	var capturedTimestamp string
	var capturedDeliveryID string
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(req *http.Request) (*http.Response, error) {
			capturedSig = req.Header.Get("X-Strait-Signature-256")
			capturedStraitSig = req.Header.Get("X-Strait-Signature")
			capturedTimestamp = req.Header.Get("X-Strait-Timestamp")
			capturedDeliveryID = req.Header.Get("X-Strait-Delivery-Id")
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", secret)
	del := newTestDelivery("run.completed", payload)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
	require.NotEmpty(t, capturedTimestamp)
	_, parseErr := strconv.ParseInt(capturedTimestamp, 10, 64)
	require.NoError(t, parseErr, "X-Strait-Timestamp is unix seconds")
	require.Equal(t, del.ID,
		capturedDeliveryID,
	)

	// X-Strait-Signature-256 follows the GitHub convention: HMAC over the raw
	// body alone (not the compound timestamp.id.body input).
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	expected := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	require.Equal(t, expected,
		capturedSig,
	)
	// X-Strait-Signature is v1=<hex> over timestamp + "." + body, the shared
	// scheme across all Strait signing paths (delivery id is a separate header).
	sigMac := hmac.New(sha256.New, []byte(secret))
	sigMac.Write([]byte(capturedTimestamp))
	sigMac.Write([]byte("."))
	sigMac.Write(payload)
	require.Equal(t, "v1="+hex.EncodeToString(sigMac.Sum(nil)), capturedStraitSig)
	require.NoError(t, straitcrypto.VerifyWebhookSignature(
		straitcrypto.SigningSecrets{Current: straitcrypto.NewSecret([]byte(secret))},
		capturedTimestamp, payload, capturedStraitSig, time.Now(),
	))
}

// TestWebhookSender_DeliveryIDHeaderIsPerDelivery verifies per-delivery identity
// is carried in the X-Strait-Delivery-ID header. The X-Strait-Signature is now
// the shared v1=<hex> scheme over timestamp + "." + body (consistent with all
// other signing paths) and intentionally does not bind the delivery ID.
func TestWebhookSender_DeliveryIDHeaderIsPerDelivery(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	secret := "my-webhook-secret"
	payload := json.RawMessage(`{"run_id":"r-1","status":"completed"}`)
	var deliveryIDs []string
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(req *http.Request) (*http.Response, error) {
			deliveryIDs = append(deliveryIDs, req.Header.Get("X-Strait-Delivery-Id"))
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", secret)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, sender.
		Send(ctx, ch,
			&domain.NotificationDelivery{
				ID: "del-1", EventType: "run.completed",

				Payload: payload,
			}))
	require.NoError(t, sender.
		Send(ctx, ch,
			&domain.NotificationDelivery{
				ID: "del-2", EventType: "run.completed",

				Payload: payload,
			}))
	require.Equal(t, []string{"del-1", "del-2"}, deliveryIDs)
}

func TestWebhookSender_HMACSignature_NoSecret_EVT160(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hasSigHeader bool
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(req *http.Request) (*http.Response, error) {
			hasSigHeader = req.Header.Get("X-Strait-Signature-256") != ""
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = sender.Send(ctx, ch, del)
	require.False(t, hasSigHeader)
}

func TestWebhookSender_EventTypeHeader(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var capturedEventType string
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(req *http.Request) (*http.Response, error) {
			capturedEventType = req.Header.Get("X-Event-Type")
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = sender.Send(ctx, ch, del)
	require.Equal(t, "run.completed",
		capturedEventType,
	)
}

func TestWebhookSender_ContentTypeJSON(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var capturedContentType string
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(req *http.Request) (*http.Response, error) {
			capturedContentType = req.Header.Get("Content-Type")
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{"key":"value"}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = sender.Send(ctx, ch, del)
	require.Equal(t, "application/json",

		capturedContentType,
	)
}

func TestWebhookSender_RequestBody(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var capturedBody []byte
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(req *http.Request) (*http.Response, error) {
			capturedBody, _ = io.ReadAll(req.Body)
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	payload := json.RawMessage(`{"run_id":"r-1","status":"completed"}`)
	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", payload)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = sender.Send(ctx, ch, del)
	require.Equal(t, string(payload), string(capturedBody))
}

func TestWebhookSender_ContextCancellation(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	transport.RegisterResponder("POST", "https://example.com/hook",
		func(req *http.Request) (*http.Response, error) {
			if err := req.Context().Err(); err != nil {
				return nil, err
			}
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
}

func TestWebhookSender_EmptyURL_EVT164(t *testing.T) {
	t.Parallel()

	sender := NewWebhookSender(nil)
	ch := newTestChannel("", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
}

func TestWebhookSender_NilClient(t *testing.T) {
	t.Parallel()

	sender := NewWebhookSender(nil)
	require.NotNil(t, sender.
		client)
}

func TestWebhookSender_EmptyPayload(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var capturedBody []byte
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(req *http.Request) (*http.Response, error) {
			capturedBody, _ = io.ReadAll(req.Body)
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
	require.Equal(t, "{}",
		string(capturedBody))
}

func TestWebhookSender_ServerHitCount(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			hits.Add(1)
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = sender.Send(ctx, ch, del)
	_ = sender.Send(ctx, ch, del)
	require.Equal(t, int32(2), hits.
		Load())
}

// testRetryOption retries like the default policy, in milliseconds.
func testRetryOption() WebhookSenderOption {
	return WithWebhookRetryPolicy(guard.RetryPolicy{
		Attempts: 3,
		Backoff:  tick.Backoff{Min: time.Millisecond, Max: 10 * time.Millisecond},
	})
}

func TestWebhookSender_RetriesOn503(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			n := hits.Add(1)
			if n == 1 {
				return httpmock.NewStringResponse(503, "service unavailable"), nil
			}
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client, testRetryOption())
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
	require.Equal(t, int32(2), hits.
		Load())
}

func TestWebhookSender_RetriesOn500_EVT161(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			n := hits.Add(1)
			if n == 1 {
				return httpmock.NewStringResponse(500, "internal server error"), nil
			}
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client, testRetryOption())
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
	require.Equal(t, int32(2), hits.
		Load())
}

func TestWebhookSender_NoRetryOn400(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			hits.Add(1)
			return httpmock.NewStringResponse(400, "bad request"), nil
		})

	sender := NewWebhookSender(client, testRetryOption())
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
	require.Equal(t, int32(1), hits.
		Load())
}

func TestWebhookSender_RetriesOn429(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			n := hits.Add(1)
			if n == 1 {
				return httpmock.NewStringResponse(429, "too many requests"), nil
			}
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client, testRetryOption())
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
	require.Equal(t, int32(2), hits.
		Load())
}

func TestWebhookSender_NoRetryOn200(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			hits.Add(1)
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client, testRetryOption())
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
	require.Equal(t, int32(1), hits.
		Load())
}

func TestWebhookSender_ExhaustsRetries(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			hits.Add(1)
			return httpmock.NewStringResponse(503, "service unavailable"), nil
		})

	sender := NewWebhookSender(client, testRetryOption())
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
	require.Equal(t, int32(3), hits.
		Load())
}

func TestWebhookSender_StatusBoundary200_EVT163(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	transport.RegisterResponder("POST", "https://example.com/hook",
		httpmock.NewStringResponder(200, "ok"))

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
}

func TestWebhookSender_StatusBoundary199(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	transport.RegisterResponder("POST", "https://example.com/hook",
		httpmock.NewStringResponder(199, ""))

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
}

func TestWebhookSender_StatusBoundary299(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	transport.RegisterResponder("POST", "https://example.com/hook",
		httpmock.NewStringResponder(299, ""))

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
}

func TestWebhookSender_StatusBoundary300(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	transport.RegisterResponder("POST", "https://example.com/hook",
		httpmock.NewStringResponder(300, ""))

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
}

func TestWebhookSender_DefaultRetryPolicy_500IsRetried(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			n := hits.Add(1)
			if n == 1 {
				return httpmock.NewStringResponse(500, "internal server error"), nil
			}
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
	require.GreaterOrEqual(t, hits.Load(),
		int32(2))
}

func TestWebhookSender_DefaultRetryPolicy_499NotRetried(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			hits.Add(1)
			return httpmock.NewStringResponse(499, "client error"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
	require.Equal(t, int32(1), hits.
		Load())
}

func TestWebhookSender_DefaultRetryPolicy_429IsRetried(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var hits atomic.Int32
	transport.RegisterResponder("POST", "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			n := hits.Add(1)
			if n == 1 {
				return httpmock.NewStringResponse(429, "too many requests"), nil
			}
			return httpmock.NewStringResponse(200, "ok"), nil
		})

	sender := NewWebhookSender(client)
	ch := newTestChannel("https://example.com/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{}`))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.NoError(t, err)
	require.GreaterOrEqual(t, hits.Load(),
		int32(2))
}

//nolint:paralleltest // swaps process state through httputil.SetLookupHostForTest
func TestWebhookSender_DefaultClientBlocksDNSRebindingAtSendTime_EVT245(t *testing.T) {
	var lookups atomic.Int32
	restore := httputil.SetLookupHostForTest(func(host string) ([]string, error) {
		if host != "rebind.test" {
			return nil, fmt.Errorf("unexpected host lookup: %s", host)
		}
		if lookups.Add(1) == 1 {
			return []string{"93.184.216.34"}, nil
		}
		return []string{"127.0.0.1"}, nil
	})
	t.Cleanup(restore)

	sender := NewWebhookSender(nil, WithWebhookRetryPolicy(guard.RetryPolicy{}))
	ch := newTestChannel("http://rebind.test/hook", "")
	del := newTestDelivery("run.completed", json.RawMessage(`{"ok":true}`))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
	require.False(t, !strings.Contains(err.
		Error(), "private address",
	) &&
		!strings.Contains(err.Error(), "resolves to private"))
	require.GreaterOrEqual(t, lookups.Load(), int32(2))
}

func TestWebhookSender_BlocksPrivateEndpointByDefault_EVT165(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	sender := NewWebhookSender(nil, WithWebhookRetryPolicy(guard.RetryPolicy{}))
	ch := newTestChannel(server.URL, "")
	del := newTestDelivery("run.completed", json.RawMessage(`{"ok":true}`))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := sender.Send(ctx, ch, del)
	require.Error(t, err)
	require.Equal(t, int32(0), hits.
		Load())
}

func TestWebhookSender_AllowsPrivateEndpointWhenConfigured(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	sender := NewWebhookSender(nil, WithWebhookRetryPolicy(guard.RetryPolicy{}), WithAllowPrivateEndpoints(true))
	ch := newTestChannel(server.URL, "")
	del := newTestDelivery("run.completed", json.RawMessage(`{"ok":true}`))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, sender.
		Send(ctx, ch,
			del))
	require.Equal(t, int32(1), hits.
		Load())
}

// Delivery is at least once, so every receiver needs the delivery id to drop
// repeats, whether or not the channel signs its requests.
func TestWebhookSender_DeliveryIDWithAndWithoutSecret_EVT310(t *testing.T) {
	t.Parallel()
	for name, secret := range map[string]string{"unsigned": "", "signed": "whsec_test"} {
		t.Run("EVT-310 "+name, func(t *testing.T) {
			t.Parallel()
			client, transport := newMockClient(t)
			var headers http.Header
			transport.RegisterResponder(http.MethodPost, "https://example.com/hook",
				func(req *http.Request) (*http.Response, error) {
					headers = req.Header.Clone()
					return httpmock.NewStringResponse(http.StatusOK, "ok"), nil
				})

			err := NewWebhookSender(client).Send(context.Background(),
				newTestChannel("https://example.com/hook", secret), newTestDelivery("approval.requested", nil))
			require.NoError(t, err)

			require.Equal(t, "del-1", headers.Get("X-Strait-Delivery-Id"))
			require.Equal(t, secret == "", headers.Get("X-Strait-Signature") == "")
		})
	}
}
