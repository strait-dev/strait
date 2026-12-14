package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

func TestCancelTaskReason(t *testing.T) {
	t.Parallel()

	canceled, stop := context.WithCancelCause(context.Background())
	stop(domain.ErrRunCanceled)
	child, cancelChild := context.WithTimeout(canceled, time.Hour)
	defer cancelChild()
	expired, cancelExpired := context.WithTimeout(context.Background(), 0)
	defer cancelExpired()
	stopped, cancelStopped := context.WithCancel(context.Background())
	cancelStopped()

	assert.Equal(t, "run canceled", cancelTaskReason(child), "PROTO-025 a canceled run says so")
	assert.Equal(t, "attempt timed out", cancelTaskReason(expired))
	assert.Equal(t, "context cancelled", cancelTaskReason(stopped))
}
