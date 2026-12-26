package pipelines

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/queue"
)

func TestRetryAfter(t *testing.T) {
	t.Parallel()

	throttled := func(wait time.Duration) error {
		return fmt.Errorf("start ready steps: %w", &queue.ThrottledError{ProjectID: "p", RetryAfter: wait})
	}
	tests := []struct {
		name     string
		attempts int
		cause    error
		failures int
		delay    time.Duration
	}{
		{name: "PIPE-194 a first failure waits one second", cause: errors.New("boom"), failures: 1, delay: time.Second},
		{name: "PIPE-194 the tenth retry waits five minutes", attempts: 9, cause: errors.New("boom"), failures: 1, delay: 5 * time.Minute},
		{name: "PIPE-194 a throttled project uses no retry", attempts: 3, cause: throttled(20 * time.Second), delay: 20 * time.Second},
		{name: "PIPE-194 a short throttle waits at least a second", cause: throttled(time.Millisecond), delay: time.Second},
		{name: "PIPE-194 a long throttle waits at most five minutes", cause: throttled(time.Hour), delay: 5 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			failures, delay := retryAfter(tt.attempts, tt.cause)
			assert.Equal(t, tt.failures, failures)
			assert.Equal(t, tt.delay, delay)
		})
	}
}
