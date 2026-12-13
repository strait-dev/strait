package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestClampBackoff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		retryAfter time.Duration
		want       time.Duration
	}{
		{name: "no Retry-After waits the minimum", retryAfter: 0, want: minClientBackoff},
		{name: "a short Retry-After is honored", retryAfter: 500 * time.Millisecond, want: 500 * time.Millisecond},
		{name: "a long Retry-After is capped", retryAfter: 30 * time.Second, want: maxClientBackoff},
	}
	for _, tt := range tests {
		t.Run("LOAD-013 "+tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, clampBackoff(tt.retryAfter))
		})
	}
}

func TestScale(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-033 a scale never takes a figure below one", func(t *testing.T) {
		t.Parallel()

		sc := scale{Duration: 0.0001, Rate: 0.0001, Size: 0.0001}

		assert.Equal(t, time.Second, sc.dur(2*time.Minute))
		assert.Equal(t, 1, sc.rate(1000))
		assert.Equal(t, 1, sc.size(10000))
	})

	t.Run("LOAD-033 a scale of one keeps the figure", func(t *testing.T) {
		t.Parallel()

		sc := scale{Duration: 1, Rate: 1, Size: 1}

		assert.Equal(t, 2*time.Minute, sc.dur(2*time.Minute))
		assert.Equal(t, 1000, sc.rate(1000))
		assert.Equal(t, 10000, sc.size(10000))
	})
}
