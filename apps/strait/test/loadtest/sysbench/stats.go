package main

import (
	"math"
	"slices"
	"time"
)

// latency is the nearest-rank percentiles of a sample, in milliseconds.
type latency struct {
	N   int     `json:"n"`
	P50 float64 `json:"p50_ms"`
	P95 float64 `json:"p95_ms"`
	P99 float64 `json:"p99_ms"`
	Max float64 `json:"max_ms"`
}

// summarize returns the nearest-rank percentiles of the durations.
func summarize(sample []time.Duration) latency {
	if len(sample) == 0 {
		return latency{}
	}
	sorted := slices.Clone(sample)
	slices.Sort(sorted)
	rank := func(p float64) float64 {
		idx := int(math.Ceil(p*float64(len(sorted)))) - 1
		return millis(sorted[min(max(idx, 0), len(sorted)-1)])
	}
	return latency{
		N:   len(sorted),
		P50: rank(0.50),
		P95: rank(0.95),
		P99: rank(0.99),
		Max: millis(sorted[len(sorted)-1]),
	}
}

func millis(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

// rate is count per second over a window, zero for an empty window.
func rate(count int, window time.Duration) float64 {
	if window <= 0 {
		return 0
	}
	return float64(count) / window.Seconds()
}

// ratio is part over whole, zero for an empty whole.
func ratio(part, whole int) float64 {
	if whole == 0 {
		return 0
	}
	return float64(part) / float64(whole)
}

// median is the middle value of the numbers, the mean of the two middle ones
// for an even count, and zero for none.
func median(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}
