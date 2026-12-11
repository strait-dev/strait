package worker

import (
	"errors"
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
)

func TestRunFailureReason_MatchesWholeWords(t *testing.T) {
	t.Parallel()

	retryable := []string{
		"no ROOM left in the target queue",
		"BLOOM filter rebuild failed",
		"ZOOM api answered with an error",
		"user is ENOMEMBER of the group",
		"subbudget exceeded",
		"see the cost limitations of the plan",
	}
	for _, msg := range retryable {
		t.Run("RUNS-309 stays retryable: "+msg, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, domain.FailureReasonJobError, runFailureReason(errors.New(msg)))
		})
	}

	final := []string{
		"process was OOM-killed",
		"container OOMKilled",
		"OOM",
		"fatal error: runtime: out of memory",
		"worker memory limit exceeded",
		"mmap: ENOMEM",
		"project budget exceeded",
		"cost limit reached",
	}
	for _, msg := range final {
		t.Run("RUNS-309 is not retried: "+msg, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, domain.FailureReasonNonRetryable, runFailureReason(errors.New(msg)))
		})
	}
}
