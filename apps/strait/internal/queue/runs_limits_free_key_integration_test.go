//go:build integration

package queue_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// A run its key limit holds back takes none of the job's free places, so the
// next run of a free key starts however many runs the claimer asks for.
func TestRunsConcurrencyFreeKeyBehindFullKey(t *testing.T) {
	for _, n := range []int{1, 3} {
		t.Run(fmt.Sprintf("RUNS-186 a free key starts behind a full key under a job limit, claiming %d", n), func(t *testing.T) {
			set := newLimitedRunSet(t, testutil.ID("project-runs-186-free"))
			set.setLimits(t, 2, 1)
			set.enqueue(t, "x")
			require.Len(t, set.claim(t, n), 1, "key x takes one of the two job places")

			set.enqueue(t, "x")
			free := set.enqueue(t, "y")

			next := set.claim(t, n)
			require.Len(t, next, 1, "the second job place goes to the run whose key is free")
			assert.Equal(t, free, next[0].ID)
			assert.Equal(t, 2, set.active(t))
		})
	}
}
