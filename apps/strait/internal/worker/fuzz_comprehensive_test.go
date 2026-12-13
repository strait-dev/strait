package worker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

// Fuzz targets that live in the worker package because they
// test types not exported to queue.

func FuzzRetryBackoffNeverNegative(f *testing.F) {
	f.Add(1, 1, 3600)
	f.Add(0, 1, 1)
	f.Add(30, 5, 3600)
	f.Fuzz(func(t *testing.T, attempt, initialSec, maxSec int) {
		if attempt < 0 || attempt > 100 || initialSec <= 0 || maxSec <= 0 {
			return
		}
		if initialSec > 86400 || maxSec > 86400 {
			return
		}
		delay := NextRetryDelayWithPolicy(attempt, domain.RetryBackoffExponential, initialSec, maxSec)
		assert.GreaterOrEqual(t, delay,
			time.Duration(0))
	})
}
