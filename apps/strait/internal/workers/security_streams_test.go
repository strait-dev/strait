package workers

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecurityStreamFlood shows a flood of worker streams from one project or
// one API key stops at its quota and leaves other tenants admitted.
func TestSecurityStreamFlood(t *testing.T) {
	t.Parallel()

	t.Run("SEC-077 a project that opens streams past its quota is refused and another project is admitted", func(t *testing.T) {
		t.Parallel()

		r := NewConnectionRegistry()
		r.maxStreamsPerProject = 5
		r.maxStreamsPerAPIKey = 0

		for i := range 5 {
			require.NoError(t, r.Register(makeWorker(fmt.Sprintf("w%d", i), "proj-noisy", "", []string{"default"}, 1)))
		}
		for i := 5; i < 50; i++ {
			err := r.Register(makeWorker(fmt.Sprintf("w%d", i), "proj-noisy", "", []string{"default"}, 1))
			require.Error(t, err)
			require.ErrorIs(t, err, ErrWorkerStreamQuotaExceeded, "flood stream %d", i)
		}

		require.NoError(t, r.Register(makeWorker("w0", "proj-quiet", "", []string{"default"}, 1)), "another project is unaffected")
	})

	t.Run("SEC-077 an API key that opens streams past its quota is refused and another key is admitted", func(t *testing.T) {
		t.Parallel()

		r := NewConnectionRegistry()
		r.maxStreamsPerProject = 0
		r.maxStreamsPerAPIKey = 3

		for i := range 3 {
			require.NoError(t, r.Register(makeWorker(fmt.Sprintf("w%d", i), "proj-1", "key-noisy", []string{"default"}, 1)))
		}
		err := r.Register(makeWorker("w9", "proj-1", "key-noisy", []string{"default"}, 1))
		require.Error(t, err)
		require.ErrorIs(t, err, ErrWorkerStreamQuotaExceeded)

		require.NoError(t, r.Register(makeWorker("w10", "proj-1", "key-quiet", []string{"default"}, 1)))
	})

	t.Run("SEC-077 streams that are still connecting count against the quota", func(t *testing.T) {
		t.Parallel()

		r := NewConnectionRegistry()
		r.maxStreamsPerProject = 4
		r.maxStreamsPerAPIKey = 0

		for range 4 {
			require.NoError(t, r.ReservePendingStream("proj-noisy", ""))
		}
		err := r.ReservePendingStream("proj-noisy", "")
		require.Error(t, err)
		require.ErrorIs(t, err, ErrWorkerStreamQuotaExceeded, "a flood of half-open streams is bounded")
		require.NoError(t, r.ReservePendingStream("proj-quiet", ""))

		r.ReleasePendingStream("proj-noisy", "")
		assert.NoError(t, r.ReservePendingStream("proj-noisy", ""), "a released slot is reusable")
	})

	t.Run("SEC-077 a closed stream frees its slot", func(t *testing.T) {
		t.Parallel()

		r := NewConnectionRegistry()
		r.maxStreamsPerProject = 1
		r.maxStreamsPerAPIKey = 0

		first := makeWorker("w1", "proj-1", "", []string{"default"}, 1)
		require.NoError(t, r.Register(first))
		require.Error(t, r.Register(makeWorker("w2", "proj-1", "", []string{"default"}, 1)))

		require.True(t, r.Deregister("w1", first.regToken))
		assert.NoError(t, r.Register(makeWorker("w2", "proj-1", "", []string{"default"}, 1)))
	})
}
