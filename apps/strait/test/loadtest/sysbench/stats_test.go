package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestSummarizeNearestRank(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 percentiles of one hundred samples are the nearest rank", func(t *testing.T) {
		t.Parallel()

		sample := make([]time.Duration, 0, 100)
		for i := 100; i >= 1; i-- {
			sample = append(sample, time.Duration(i)*time.Millisecond)
		}

		got := summarize(sample)

		assert.Equal(t, 100, got.N)
		assert.InDelta(t, 50, got.P50, 0.001)
		assert.InDelta(t, 95, got.P95, 0.001)
		assert.InDelta(t, 99, got.P99, 0.001)
		assert.InDelta(t, 100, got.Max, 0.001)
	})

	t.Run("LOAD-033 an empty sample is all zero", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, latency{}, summarize(nil))
	})

	t.Run("LOAD-033 one sample is every percentile", func(t *testing.T) {
		t.Parallel()

		got := summarize([]time.Duration{7 * time.Millisecond})

		assert.InDelta(t, 7, got.P50, 0.001)
		assert.InDelta(t, 7, got.P99, 0.001)
	})
}

func TestRateRatioMedian(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 rate divides by seconds and survives an empty window", func(t *testing.T) {
		t.Parallel()

		assert.InDelta(t, 500, rate(1000, 2*time.Second), 0.001)
		assert.Zero(t, rate(10, 0))
	})

	t.Run("LOAD-033 ratio survives an empty whole", func(t *testing.T) {
		t.Parallel()

		assert.InDelta(t, 0.25, ratio(1, 4), 0.001)
		assert.Zero(t, ratio(1, 0))
	})

	t.Run("LOAD-033 median of an odd and an even count", func(t *testing.T) {
		t.Parallel()

		assert.InDelta(t, 3, median([]float64{5, 1, 3}), 0.001)
		assert.InDelta(t, 2.5, median([]float64{4, 1, 3, 2}), 0.001)
		assert.Zero(t, median(nil))
	})
}
