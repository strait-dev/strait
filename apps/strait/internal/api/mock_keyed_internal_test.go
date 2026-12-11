package api

import (
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A table of per-mock state must not keep a finished test's mock, and with it
// the servers and requests the mock recorded, alive until the binary exits.
func TestMockKeyedReleasesTheMock(t *testing.T) {
	t.Parallel()

	var table mockKeyed[func() int]
	mock := &APIStoreMock{}
	table.set(mock, func() int { return 7 })

	t.Run("MEM-001 an entry is found while its mock is alive", func(t *testing.T) {
		t.Parallel()

		fn, ok := table.get(mock)

		require.True(t, ok)
		assert.Equal(t, 7, fn())
	})

	t.Run("MEM-001 an entry goes with its mock", func(t *testing.T) {
		t.Parallel()

		mock = nil
		require.Eventually(t, func() bool {
			runtime.GC()
			table.mu.Lock()
			defer table.mu.Unlock()
			return len(table.entries) == 0
		}, 5*time.Second, 10*time.Millisecond, "the table still holds the collected mock")
	})
}
