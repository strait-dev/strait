//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func TestDeleteAuditDeadletterOlderThanWithAudit_CompetingReapers(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	old := time.Now().UTC().Add(-60 * 24 * time.Hour)
	projects := []string{testutil.ID("proj-dlq-a"), testutil.ID("proj-dlq-b")}
	const rows = 1500
	for i := range rows {
		require.NoError(t, q.CreateAuditEventDeadletter(ctx, &domain.AuditEvent{
			ID: testutil.ID(fmt.Sprintf("dlq-old-%d", i)), ProjectID: projects[i%2], ActorID: "a", ActorType: "user",
			Action: domain.AuditActionJobTriggered, ResourceType: "job", ResourceID: testutil.ID("j"),
			Details: json.RawMessage(`{}`), CreatedAt: old,
		}, "x", 0))
	}

	t.Run("EVT-132 reapers that run at once drop each row once and count it once", func(t *testing.T) {
		cutoff := time.Now().UTC().Add(-30 * 24 * time.Hour)
		var (
			wg      = tasks.New(t)
			mu      sync.Mutex
			dropped int64
		)
		for range 3 {
			wg.Go(func() {
				for {
					got, err := q.DeleteAuditDeadletterOlderThanWithAudit(ctx, cutoff, 30)
					if err != nil {
						t.Errorf("unexpected error: %v", err)
						return
					}
					n := lo.Sum(lo.Values(got))
					mu.Lock()
					dropped += n
					mu.Unlock()
					if n == 0 {
						return
					}
				}
			})
		}
		wg.Wait()

		assert.EqualValues(t, rows, dropped, "a row was dropped twice or not at all")
		left, err := q.CountAuditEventsDeadletter(ctx)
		require.NoError(t, err)
		assert.Zero(t, left)
		var marked int64
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT COALESCE(sum((data->>'dropped_count')::bigint), 0) FROM record_entries
			WHERE action = $1 AND subject_type = 'audit_events_deadletter'`,
			domain.AuditActionDeadletterAged).Scan(&marked))
		assert.EqualValues(t, rows, marked, "the audit markers do not add up to the rows dropped")
	})
}
