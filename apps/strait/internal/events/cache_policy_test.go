package events

import (
	"os"
	"regexp"
	"slices"
	"testing"

	straitcache "strait/internal/cache"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// invalidatedNamespaces is the cache namespace each topic invalidates.
func invalidatedNamespaces() map[string]string {
	out := make(map[string]string, len(cacheKeys)+len(projectStateTopics))
	for _, topic := range projectStateTopics {
		out[topic] = domain.ProjectStateCacheNamespace
	}
	for aggregate, target := range cacheKeys {
		out[cacheTopicPrefix+aggregate] = target.namespace
	}
	return out
}

// Every strongly consistent cache is repaired through the outbox: each of its
// source tables publishes on one of its topics, and the relay turns each topic
// into an invalidation of a namespace the policy covers.
func TestStrongCachePoliciesHaveOutboxInvalidation(t *testing.T) {
	t.Parallel()
	migration, err := os.ReadFile("../../migrations/000011_events_outbox.up.sql")
	require.NoError(t, err)
	invalidated := invalidatedNamespaces()

	for _, policy := range straitcache.StrongNamespacePolicies {
		t.Run("EVT-037 "+policy.Namespace, func(t *testing.T) {
			t.Parallel()
			require.NotEmpty(t, policy.OutboxTopics)
			namespaces := make([]string, 0, len(policy.OutboxTopics))
			for _, topic := range policy.OutboxTopics {
				namespace, ok := invalidated[topic]
				require.True(t, ok, "the relay does not handle %s", topic)
				namespaces = append(namespaces, namespace)
			}
			assert.True(t, slices.Contains(namespaces, policy.Namespace),
				"no topic invalidates %s", policy.Namespace)

			for _, table := range policy.Tables {
				for _, change := range []string{"INSERT", "UPDATE", "DELETE"} {
					trigger := regexp.MustCompile(`AFTER ` + change + ` ON ` + table + `\n`)
					assert.True(t, trigger.Match(migration), "%s has no %s capture trigger", table, change)
				}
			}
		})
	}
}
