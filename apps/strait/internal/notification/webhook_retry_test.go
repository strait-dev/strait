package notification

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick/guard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/httputil"
)

// answer is one scripted reply of a receiver.
type answer struct {
	status     int
	err        error
	retryAfter string
}

// scriptedReceiver gives its answers in order, the last one again and again, and records when it
// was asked.
type scriptedReceiver struct {
	answers []answer
	asked   []time.Time
}

func (r *scriptedReceiver) RoundTrip(req *http.Request) (*http.Response, error) {
	r.asked = append(r.asked, time.Now())
	a := r.answers[min(len(r.asked), len(r.answers))-1]
	if a.err != nil {
		return nil, a.err
	}
	header := http.Header{}
	if a.retryAfter != "" {
		header.Set("Retry-After", a.retryAfter)
	}
	return &http.Response{StatusCode: a.status, Header: header, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
}

func (r *scriptedReceiver) waits() []time.Duration {
	waits := []time.Duration{}
	for i := 1; i < len(r.asked); i++ {
		waits = append(waits, r.asked[i].Sub(r.asked[i-1]))
	}
	return waits
}

// TestEVT161_WhenANotificationWebhookIsSentAgain holds the attempts of the default policy, the
// exact waits between them, and which answers are worth another one.
func TestEVT161_WhenANotificationWebhookIsSentAgain(t *testing.T) {
	t.Parallel()
	all := []time.Duration{time.Second, 2 * time.Second}
	none := []time.Duration{}

	for _, test := range []struct {
		name    string
		answers []answer
		waits   []time.Duration
		ok      bool
	}{
		{"a success is sent once", []answer{{status: 204}}, none, true},
		{"a 500 is sent three times, after one and two seconds", []answer{{status: 500}}, all, false},
		{"a 599 too", []answer{{status: 599}}, all, false},
		{"a 429 too", []answer{{status: 429}}, all, false},
		{"a transport error too", []answer{{err: errors.New("connection refused")}}, all, false},
		{"a timeout of the client too", []answer{{err: context.DeadlineExceeded}}, all, false},
		{"it stops at the first success", []answer{{status: 503}, {status: 200}}, all[:1], true},
		{"it stops at the first final answer", []answer{{status: 503}, {status: 410}}, all[:1], false},
		{"a 400 is final", []answer{{status: 400}}, none, false},
		{"a 499 is final", []answer{{status: 499}}, none, false},
		{"a redirect is final", []answer{{status: 302}}, none, false},
	} {
		t.Run("EVT-161 "+test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				receiver := &scriptedReceiver{answers: test.answers}
				err := sendTo(t.Context(), receiver)
				assert.Equal(t, test.ok, err == nil, "%v", err)
				assert.Equal(t, test.waits, receiver.waits())
			})
		})
	}

	for _, test := range []struct {
		name, header string
		waits        []time.Duration
	}{
		{"a longer wait is honored", "3", []time.Duration{3 * time.Second, 3 * time.Second}},
		{"a shorter one does not hurry the next attempt", "1", all},
		{"none is longer than four seconds", "3600", []time.Duration{webhookMaxRetryDelay, webhookMaxRetryDelay}},
		{"a huge number is cut too", "9223372036854775807", []time.Duration{webhookMaxRetryDelay, webhookMaxRetryDelay}},
		{"a date counts from now", "Sat, 01 Jan 2000 00:00:04 GMT", []time.Duration{4 * time.Second, 2 * time.Second}},
		{"a date in the past is ignored", "Fri, 31 Dec 1999 00:00:00 GMT", all},
		{"a negative number is ignored", "-5", all},
		{"a malformed value is ignored", "soon", all},
	} {
		t.Run("EVT-161 Retry-After "+test.name, func(t *testing.T) {
			t.Parallel()
			// The clock of a synctest bubble starts at the year 2000.
			synctest.Test(t, func(t *testing.T) {
				receiver := &scriptedReceiver{answers: []answer{{status: 429, retryAfter: test.header}}}
				require.EqualError(t, sendTo(t.Context(), receiver), "webhook returned status 429")
				assert.Equal(t, test.waits, receiver.waits())
			})
		})
	}

	t.Run("EVT-161 the zero policy sends once", func(t *testing.T) {
		t.Parallel()
		receiver := &scriptedReceiver{answers: []answer{{status: 500}}}
		require.Error(t, sendTo(t.Context(), receiver, WithWebhookRetryPolicy(guard.RetryPolicy{})))
		assert.Len(t, receiver.asked, 1)
	})

	t.Run("EVT-161 a caller that gives up ends the wait", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			receiver := &scriptedReceiver{answers: []answer{{status: 500}}}
			ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
			defer cancel()
			start := time.Now()
			require.Error(t, sendTo(ctx, receiver))
			assert.Equal(t, 1500*time.Millisecond, time.Since(start))
			assert.Len(t, receiver.asked, 2)
		})
	})
}

func sendTo(ctx context.Context, receiver http.RoundTripper, opts ...WebhookSenderOption) error {
	client := &http.Client{Transport: receiver, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	opts = append(opts, func(w *WebhookSender) { w.destinations = httputil.AllowPrivate(true) })
	return NewWebhookSender(client, opts...).
		Send(ctx, newTestChannel("https://127.0.0.1/hook", ""), newTestDelivery("run.completed", json.RawMessage(`{}`)))
}
