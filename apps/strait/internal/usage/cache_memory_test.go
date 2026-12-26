package usage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The guard against a stale count must not keep an entry for every project that
// ever used anything.
func TestCountsKeepNothingForAnIdleProject_USE132(t *testing.T) {
	t.Parallel()
	counts := NewCounts(NewMemoryCache(nil), time.Minute)
	for i := range 1000 {
		project := fmt.Sprintf("p%d", i)
		counts.Applied(t.Context(), project, MeterRuns, 1, fixedNow)
		_, err := counts.Used(t.Context(), project, MeterRuns, WindowAt(PeriodDay, fixedNow), func(context.Context) (int64, error) {
			counts.Applied(t.Context(), project, MeterRuns, 1, fixedNow)
			return 1, nil
		})
		require.NoError(t, err)
	}
	assert.Empty(t, counts.loading)
}
