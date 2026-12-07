//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

// insertTestChain appends n entries to the project's chain and returns their ids
// in chain order.
func insertTestChain(ctx context.Context, t *testing.T, q *store.Queries, projectID string, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range n {
		ev := &domain.AuditEvent{
			ProjectID:    projectID,
			ActorID:      "actor",
			ActorType:    "user",
			Action:       domain.AuditActionJobCreated,
			ResourceType: "job",
			ResourceID:   testutil.ID("job-" + projectID),
			Details:      json.RawMessage(`{"i":` + strconv.Itoa(i) + `}`),
		}
		require.NoError(t, q.AppendAuditEvents(ctx, ev))
		ids[i] = ev.ID
	}
	return ids
}
