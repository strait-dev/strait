package usage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fixedNow is a mid-month, mid-day instant so day and month windows are both open.
var fixedNow = time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

type harness struct {
	svc   *Service
	store *MemoryStore
	clock *clock
}

func newHarness(t *testing.T, limitsJSON string, mode Mode, mutate ...func(*Options)) *harness {
	t.Helper()
	limits, err := ParseLimits(limitsJSON)
	require.NoError(t, err)
	store := NewMemoryStore()
	clk := &clock{t: fixedNow}
	opts := Options{Store: store, Limits: limits, Mode: mode, Now: clk.now}
	for _, m := range mutate {
		m(&opts)
	}
	svc, err := New(opts)
	require.NoError(t, err)
	return &harness{svc: svc, store: store, clock: clk}
}

func (h *harness) used(t *testing.T, project string, meter Meter) int64 {
	t.Helper()
	got, err := h.store.Used(t.Context(), nil, project, meter, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	return got
}
