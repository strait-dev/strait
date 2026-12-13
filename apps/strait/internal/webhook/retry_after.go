package webhook

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// maxRetryAfter caps how long a receiver can hold a delivery back with a
// Retry-After header. It matches the retry backoff cap so a receiver cannot park
// a delivery longer than the policy would.
const maxRetryAfter = maxWebhookBackoff

// retryAfterDelay reads a Retry-After header, given either as whole seconds or
// as an HTTP date, and returns the wait it asks for relative to now. A missing,
// malformed, negative, or past value returns zero, so the caller falls back to
// its own backoff. The result never exceeds maxRetryAfter.
func retryAfterDelay(header http.Header, now time.Time) time.Duration {
	value := strings.TrimSpace(header.Get("Retry-After"))
	if value == "" {
		return 0
	}
	var delay time.Duration
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds <= 0 {
			return 0
		}
		if seconds > int64(maxRetryAfter/time.Second) {
			return maxRetryAfter
		}
		delay = time.Duration(seconds) * time.Second
	} else if at, err := http.ParseTime(value); err == nil {
		delay = at.Sub(now)
	}
	switch {
	case delay <= 0:
		return 0
	case delay > maxRetryAfter:
		return maxRetryAfter
	default:
		return delay
	}
}
