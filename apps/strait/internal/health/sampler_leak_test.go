package health

import (
	"context"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// Not parallel: it counts the goroutines of the whole process.
//
//nolint:paralleltest // checks for leaked goroutines across the process
func TestREST188_AStoppedSamplerLeavesNoGoroutine(t *testing.T) {
	before := goleak.IgnoreCurrent()
	sampler := NewSampler(NewRegistry(), SamplerConfig{Interval: time.Millisecond})
	sampler.Start(t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	sampler.Verdict(ctx)

	sampler.Stop()

	goleak.VerifyNone(t, before)
}
