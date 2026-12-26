package dispatch

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// callStatus calls an endpoint that answers status with headers.
func callStatus(t *testing.T, status int, headers map[string]string) error {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for name, value := range headers {
			w.Header().Set(name, value)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	_, err := Call(context.Background(), testHTTPTarget(NewHTTPClient(HTTPClientConfig{AllowPrivateEndpoints: true}), srv.URL), nil, testOptions())
	return err
}

func requireRejected(t *testing.T, err error) *TargetRejectedError {
	t.Helper()
	var rejected *TargetRejectedError
	require.ErrorAs(t, err, &rejected)
	return rejected
}

func TestTargetRejected(t *testing.T) {
	t.Parallel()

	t.Run("DISP-061 a 3xx is a rejection that is not retried", func(t *testing.T) {
		t.Parallel()
		for _, status := range []int{300, 301, 302, 303, 307, 308} {
			rejected := requireRejected(t, callStatus(t, status, map[string]string{"Location": "https://elsewhere.example/?token=redirect-secret"}))
			assert.Equal(t, status, rejected.Status)
			assert.False(t, rejected.Retryable(), "status %d", status)
			assert.NotContains(t, rejected.Error(), "redirect-secret")
		}
	})

	t.Run("DISP-061 a Location that does not parse never reaches the error", func(t *testing.T) {
		t.Parallel()
		err := callStatus(t, http.StatusFound, map[string]string{"Location": "http://[redirect-secret"})

		rejected := requireRejected(t, err)
		assert.Equal(t, http.StatusFound, rejected.Status)
		assert.NotContains(t, err.Error(), "redirect-secret")
	})

	t.Run("DISP-097 408 and 425 are retried", func(t *testing.T) {
		t.Parallel()
		for _, status := range []int{http.StatusRequestTimeout, http.StatusTooEarly} {
			rejected := requireRejected(t, callStatus(t, status, nil))
			assert.True(t, rejected.Retryable(), "status %d", status)
		}
		for _, status := range []int{http.StatusBadRequest, http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity} {
			rejected := requireRejected(t, callStatus(t, status, nil))
			assert.False(t, rejected.Retryable(), "status %d", status)
		}
	})

	t.Run("DISP-098 429 is retried with and without Retry-After", func(t *testing.T) {
		t.Parallel()
		bare := requireRejected(t, callStatus(t, http.StatusTooManyRequests, nil))
		assert.True(t, bare.Retryable())
		assert.Zero(t, bare.RetryAfter)

		asked := requireRejected(t, callStatus(t, http.StatusTooManyRequests, map[string]string{"Retry-After": "120"}))
		assert.True(t, asked.Retryable())
		assert.Equal(t, 2*time.Minute, asked.RetryAfter)
	})

	t.Run("DISP-098 Retry-After reads seconds and dates and ignores what it cannot use", func(t *testing.T) {
		t.Parallel()
		now := time.Date(2030, time.January, 1, 12, 0, 0, 0, time.UTC)
		cases := map[string]time.Duration{
			"":            0,
			"soon":        0,
			"-5":          0,
			"0":           0,
			" 30 ":        30 * time.Second, //nolint:gocritic // surrounding space is the case under test
			"99999999999": maxRetryAfterSeconds * time.Second,
			now.Add(time.Minute).Format(http.TimeFormat):  time.Minute,
			now.Add(-time.Minute).Format(http.TimeFormat): 0,
		}
		for value, want := range cases {
			assert.Equal(t, want, parseRetryAfter(value, now), "Retry-After %q", value)
		}
	})
}

func TestTransportErrorKinds(t *testing.T) {
	t.Parallel()

	guarded := NewHTTPClient(HTTPClientConfig{})

	t.Run("a private address is blocked and is not echoed", func(t *testing.T) {
		t.Parallel()
		_, err := Call(context.Background(), testHTTPTarget(guarded, "http://169.254.169.254/latest?token=url-secret"), nil, testOptions())

		require.ErrorIs(t, err, ErrTargetBlocked)
		assert.NotContains(t, err.Error(), "url-secret")
		assert.NotContains(t, err.Error(), "169.254.169.254")
	})

	t.Run("a name that does not resolve is unreachable, not blocked", func(t *testing.T) {
		t.Parallel()
		_, err := Call(context.Background(), testHTTPTarget(guarded, "http://no-such-host.invalid/hook"), nil, testOptions())

		require.ErrorIs(t, err, ErrTargetUnreachable)
		require.NotErrorIs(t, err, ErrTargetBlocked)
	})

	t.Run("a refused connection is unreachable", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.NotFoundHandler())
		target := srv.URL
		srv.Close()

		_, err := Call(context.Background(), testHTTPTarget(NewHTTPClient(HTTPClientConfig{AllowPrivateEndpoints: true}), target+"/?token=url-secret"), nil, testOptions())

		require.ErrorIs(t, err, ErrTargetUnreachable)
		assert.NotContains(t, err.Error(), "url-secret")
	})

	t.Run("an endpoint that does not answer in time timed out", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			// The server only sees the caller leave once the body is read.
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		}))
		t.Cleanup(srv.Close)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		result, err := Call(ctx, testHTTPTarget(srv.Client(), srv.URL), []byte(`{}`), testOptions())

		require.ErrorIs(t, err, ErrCallTimedOut)
		assert.True(t, result.AttemptExpired)
	})
}

// WFL-007: a call that found nobody is told apart from one the app was too slow for and from an address the guard
// refused, because only the first is worth a longer wait.
func TestNotReached(t *testing.T) {
	t.Parallel()
	timeout := &net.DNSError{Err: "i/o timeout", IsTimeout: true}
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"no error":               {nil, false},
		"connection refused":     {&url.Error{Op: "Post", Err: &net.OpError{Op: "dial", Err: errors.New("connection refused")}}, true},
		"the host does not dial": {&url.Error{Op: "Post", Err: &net.OpError{Op: "dial", Err: timeout}}, true},
		"the connection broke":   {&url.Error{Op: "Post", Err: io.EOF}, true},
		"the name is unknown":    {&url.Error{Op: "Post", Err: errors.New("ssrf: DNS lookup failed")}, true},
		"the call ran too long":  {&url.Error{Op: "Post", Err: context.DeadlineExceeded}, false},
		"a slow answer":          {&net.OpError{Op: "read", Err: timeout}, false},
		"the guard refused":      {&url.Error{Op: "Post", Err: errors.New("ssrf: blocked private dial address")}, false},
		"Strait stops":           {&url.Error{Op: "Post", Err: context.Canceled}, false},
	} {
		assert.Equal(t, tc.want, NotReached(tc.err), name)
	}
}
