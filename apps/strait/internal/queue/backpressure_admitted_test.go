package queue

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRUNS298_ATokenTakenBeforeTheTransactionIsSpentOnce(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-298 the enqueue spends the advance token and asks the bucket for nothing", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ctx := WithAdmittedEnqueue(context.Background(), "proj", 1)

		require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"))

		assert.Empty(t, ledger.statements())
	})

	t.Run("RUNS-298 a second run of the request takes its own token", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ctx := WithAdmittedEnqueue(context.Background(), "proj", 1)

		require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"))
		require.NoError(t, b.consumeForRun(ctx, ledger.db(), "proj"))

		assert.Equal(t, []int{1}, ledger.statements(), "one run was paid for in advance, the other asks for one token")
	})

	t.Run("RUNS-298 tokens of one project pay for no run of another", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())
		ctx := WithAdmittedEnqueue(context.Background(), "proj", 1)

		require.NoError(t, b.consumeForRun(ctx, ledger.db(), "other"))

		assert.Equal(t, []int{1}, ledger.statements())
	})

	t.Run("RUNS-298 a request that took nothing asks the bucket as before", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := leasedBackpressure(ledger.db())

		require.NoError(t, b.consumeForRun(context.Background(), ledger.db(), "proj"))

		assert.Equal(t, []int{1}, ledger.statements())
		assert.Equal(t, context.Background(), WithAdmittedEnqueue(context.Background(), "", 1), "no project, no marker")
	})
}
