package scheduler

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestDefaultWatchedQueries_PinQueuedStatusClauses(t *testing.T) {
	t.Parallel()

	queriesByName := make(map[string]WatchedQuery)
	for _, watched := range DefaultWatchedQueries() {
		queriesByName[watched.Name] = watched
	}

	queuedStatusClause := "state = '" + string(domain.RunStateQueued) + "'"
	for _, name := range []string{"ClaimCandidates", "DueRetries", "OldestQueuedAge"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			watched, ok := queriesByName[name]
			require.True(t, ok)
			require.Contains(t, watched.SQL, queuedStatusClause)
		})
	}
}
