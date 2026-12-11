package notification

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countedBody struct {
	io.Reader

	closed *atomic.Int32
}

func (b countedBody) Close() error {
	b.closed.Add(1)
	return nil
}

// An answer whose body stays open keeps its connection out of the pool, so every
// answer of every attempt is closed, including the one that ends the retries.
func TestWebhookSender_ExhaustedRetriesCloseEveryBody_EVT320(t *testing.T) {
	t.Parallel()
	client, transport := newMockClient(t)

	var opened, closed atomic.Int32
	transport.RegisterResponder(http.MethodPost, "https://example.com/hook",
		func(_ *http.Request) (*http.Response, error) {
			opened.Add(1)
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{},
				Body:       countedBody{Reader: strings.NewReader("unavailable"), closed: &closed},
			}, nil
		})

	sender := NewWebhookSender(client, testRetryOption())
	err := sender.Send(context.Background(),
		newTestChannel("https://example.com/hook", ""),
		newTestDelivery("run.failed", json.RawMessage(`{}`)))

	require.Error(t, err)
	assert.Equal(t, int32(3), opened.Load())
	assert.Equal(t, opened.Load(), closed.Load())
}
