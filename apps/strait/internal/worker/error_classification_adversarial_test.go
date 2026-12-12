package worker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestClassifyError_HTTP399 verifies that the top of the 3xx range is a
// rejection that is not retried, like every other redirect.
func TestClassifyError_HTTP399(t *testing.T) {
	t.Parallel()
	err := &domain.EndpointError{StatusCode: 399, Body: "not found"}
	require.Equal(t, domain.FailureReasonNonRetryable, runFailureReason(err))
}

// TestClassifyError_RetryableClientStatuses_DISP107 holds that 408 and 425 ask to be
// tried again while the other client errors do not.
func TestClassifyError_RetryableClientStatuses_DISP107(t *testing.T) {
	t.Parallel()
	for status, retried := range map[int]bool{408: true, 425: true, 429: true, 404: false, 409: false, 422: false} {
		reason := runFailureReason(&domain.EndpointError{StatusCode: status})
		require.Equal(t, retried, !reason.NeverRetry(), "status %d mapped to %s", status, reason)
	}
}

// TestClassifyError_HTTP400 verifies that status 400 is non_retryable.
func TestClassifyError_HTTP400(t *testing.T) {
	t.Parallel()
	err := &domain.EndpointError{StatusCode: 400, Body: "bad request"}
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonNonRetryable,
		got,
	)
}

// TestClassifyError_HTTP401 verifies that status 401 is non_retryable.
func TestClassifyError_HTTP401(t *testing.T) {
	t.Parallel()
	err := &domain.EndpointError{StatusCode: 401, Body: "unauthorized"}
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonNonRetryable,
		got)
}

// TestClassifyError_HTTP403_DISP096_RUNS111 verifies that status 403 is non_retryable.
func TestClassifyError_HTTP403_DISP096_RUNS111(t *testing.T) {
	t.Parallel()
	err := &domain.EndpointError{StatusCode: 403, Body: "forbidden"}
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonNonRetryable,
		got)
}

// TestClassifyError_HTTP429 verifies that status 429 is a job error.
func TestClassifyError_HTTP429(t *testing.T) {
	t.Parallel()
	err := &domain.EndpointError{StatusCode: 429, Body: "too many requests"}
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonJobError,

		got)
}

// TestClassifyError_HTTP499 verifies that status 499 is non_retryable.
func TestClassifyError_HTTP499(t *testing.T) {
	t.Parallel()
	err := &domain.EndpointError{StatusCode: 499, Body: "client closed"}
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonNonRetryable,
		got,
	)
}

// TestClassifyError_HTTP500_RUNS113 verifies that status 500 is a job error.
func TestClassifyError_HTTP500_RUNS113(t *testing.T) {
	t.Parallel()
	err := &domain.EndpointError{StatusCode: 500, Body: "internal server error"}
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonJobError,
		got,
	)
}

// TestClassifyError_HTTP600_DISP100 verifies that status 600 is a job error.
func TestClassifyError_HTTP600_DISP100(t *testing.T) {
	t.Parallel()
	err := &domain.EndpointError{StatusCode: 600, Body: "non-standard"}
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonJobError,
		got,
	)
}

// TestClassifyError_ContextDeadline verifies that context.DeadlineExceeded is a job error.
func TestClassifyError_ContextDeadline(t *testing.T) {
	t.Parallel()
	got := runFailureReason(context.DeadlineExceeded)
	require.Equal(t,
		domain.
			FailureReasonJobError,
		got,
	)
}

// TestClassifyError_ContextCanceledAdversarial verifies that context.Canceled is a system error.
func TestClassifyError_ContextCanceledAdversarial(t *testing.T) {
	t.Parallel()
	got := runFailureReason(context.Canceled)
	require.Equal(t,
		domain.
			FailureReasonSystemError,

		got,
	)
}

// TestClassifyError_ConnectionRefused verifies that connection refused errors mean unreachable.
func TestClassifyError_ConnectionRefused(t *testing.T) {
	t.Parallel()
	err := errors.New("dial tcp 127.0.0.1:8080: connection refused")
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonUnreachable,

		got)
}

// TestClassifyError_OOM verifies RUNS-114: out of memory is never retried.
func TestClassifyError_OOM(t *testing.T) {
	t.Parallel()
	err := errors.New("process killed: out of memory")
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonNonRetryable,
		got)
}

// TestClassifyError_BudgetExceeded verifies RUNS-114: a spent budget is never retried.
func TestClassifyError_BudgetExceeded(t *testing.T) {
	t.Parallel()
	err := errors.New("operation failed: budget exceeded for project xyz")
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonNonRetryable,
		got,
	)
}

// TestClassifyError_DeeplyWrapped verifies classification through 10 levels of error wrapping.
func TestClassifyError_DeeplyWrapped(t *testing.T) {
	t.Parallel()
	var err error = &domain.EndpointError{StatusCode: 429, Body: "rate limited"}
	for i := range 10 {
		err = fmt.Errorf("wrap level %d: %w", i, err)
	}
	got := runFailureReason(err)
	require.Equal(t,
		domain.
			FailureReasonJobError,

		got)
}

// TestClassifyError_NilError verifies that nil errors are job errors.
func TestClassifyError_NilError(t *testing.T) {
	t.Parallel()
	got := runFailureReason(nil)
	require.Equal(t,
		domain.
			FailureReasonJobError,
		got,
	)
}

// FuzzClassifyError holds that every error maps to a known failure reason.
func FuzzClassifyError(f *testing.F) {
	f.Add("connection refused")
	f.Add("out of memory")
	f.Add("budget exceeded")
	f.Add("some random error")
	f.Add("")
	f.Add("endpoint returned 500: internal server error")
	f.Fuzz(func(t *testing.T, msg string) {
		err := fmt.Errorf("%s", msg)
		require.True(t, runFailureReason(err).Valid())
	})
}

// TestFallbackWorthTrying_Errors holds which primary failures reach the
// fallback endpoint.
func TestFallbackWorthTrying_Errors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "deadline", err: context.DeadlineExceeded, want: true},
		{name: "canceled", err: context.Canceled, want: true},
		{name: "connection refused", err: errors.New("dial tcp: connection refused"), want: true},
		{name: "rate limited", err: &domain.EndpointError{StatusCode: 429}, want: true},
		{name: "request timeout", err: &domain.EndpointError{StatusCode: 408}, want: true},
		{name: "client error", err: &domain.EndpointError{StatusCode: 400}, want: false},
		{name: "unauthorized", err: &domain.EndpointError{StatusCode: 401}, want: false},
		{name: "server error", err: &domain.EndpointError{StatusCode: 500}, want: false},
		{name: "other", err: errors.New("something else"), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, fallbackWorthTrying(tc.err))
		})
	}
}

// TestErrorHash_UTF8Truncation verifies that multi-byte characters at the 200-char boundary
// are not split, producing a valid and consistent hash.
func TestErrorHash_UTF8Truncation(t *testing.T) {
	t.Parallel()
	// Build a string of exactly 200 multi-byte runes followed by more content.
	// Each rune is 3 bytes in UTF-8, so byte length > 200 but rune count = 200+extra.
	runes := strings.Repeat("\u4e16", 199) + "\u4e16" + "extra content after boundary"
	h1 := errorHash(runes)
	require.Len(t, h1,
		16)

	// Hash should be identical when called again.
	h2 := errorHash(runes)
	require.Equal(t,
		h2, h1,
	)
}

// TestErrorHash_EmptyMessage verifies that an empty string produces a valid hash.
func TestErrorHash_EmptyMessage(t *testing.T) {
	t.Parallel()
	h := errorHash("")
	require.Len(t, h,
		16)
}

// TestErrorHash_LongMessage verifies that a 10KB message produces a valid 16-char hash.
func TestErrorHash_LongMessage(t *testing.T) {
	t.Parallel()
	msg := strings.Repeat("x", 10240)
	h := errorHash(msg)
	require.Len(t, h,
		16)
}

// TestErrorHash_Consistency verifies that the same message always produces the same hash.
func TestErrorHash_Consistency(t *testing.T) {
	t.Parallel()
	msg := "some deterministic error message"
	h1 := errorHash(msg)
	h2 := errorHash(msg)
	require.Equal(t,
		h2, h1,
	)

	// Different messages should (almost certainly) produce different hashes.
	h3 := errorHash("a completely different error message")
	require.NotEqual(t, h3,
		h1)
}

// FuzzErrorHashAdversarial fuzz-tests that errorHash always returns a 16-char hex string
// and is consistent for the same input.
func FuzzErrorHashAdversarial(f *testing.F) {
	f.Add("hello world")
	f.Add("")
	f.Add(strings.Repeat("a", 300))
	f.Add("\x00\xff\xfe")
	f.Fuzz(func(t *testing.T, msg string) {
		h1 := errorHash(msg)
		require.Len(t, h1,
			16)

		h2 := errorHash(msg)
		require.Equal(t,
			h2, h1,
		)
	})
}
