//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCreateWebhookSubscriptionDuplicate pins that a second active
// subscription for the same project and URL is refused without aborting the
// surrounding transaction. The API runs a request inside one transaction and
// commits it after a client error; an aborted transaction turned the refusal
// into a 500 "security context commit failed" instead of a 409.
func TestCreateWebhookSubscriptionDuplicate(t *testing.T) {
	t.Run("EVT-077 a duplicate URL is refused and the transaction stays usable", testDuplicateWebhookSubscriptionKeepsTxUsable)
}

func testDuplicateWebhookSubscriptionKeepsTxUsable(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-ws-dup-" + newID())
	url := "https://example.com/hook-" + newID()
	newSub := func() *domain.WebhookSubscription {
		return &domain.WebhookSubscription{
			ProjectID:  projectID,
			WebhookURL: url,
			EventTypes: []string{"run.completed"},
			Secret:     "secret",
			Active:     true,
		}
	}
	require.NoError(t, q.CreateWebhookSubscription(ctx, newSub()))

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	txq := store.New(tx)

	err = txq.CreateWebhookSubscription(ctx, newSub())
	require.ErrorIs(t, err, store.ErrWebhookSubscriptionDuplicate)

	var one int
	assert.NoError(t, tx.QueryRow(ctx, `SELECT 1`).Scan(&one), "the transaction stays usable after the refusal")
	assert.NoError(t, tx.Commit(ctx), "the refusal does not abort the transaction")

	count, err := q.CountWebhookSubscriptionsByProject(ctx, projectID)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}
