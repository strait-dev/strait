//nolint:forcetypeassert // a wrong type in a test double fails the test either way
package queue

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
)

// A group of step ends enqueues the runs that follow all of them in one batch, which takes its
// tokens from the process lease only when the lease holds all of them. PrepareLease therefore
// builds a lease as large as the group needs, bounded by what one process may hold for a project.
func TestBackpressure_PrepareLeaseSizesTheLeaseToTheWantedTokens(t *testing.T) {
	t.Parallel()

	t.Run("a want beyond a lease takes the shortfall in one statement", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := NewBackpressure(ledger.db(), BackpressureConfig{DefaultMaxTokens: 1000, DefaultRefillPerSec: 100, LocalLeaseSize: 10}, true)
		b.addLocalLease("proj", 5)

		b.PrepareLease(context.Background(), "proj", 60)

		assert.Equal(t, []int{55}, ledger.statements(), "one statement for the 55 tokens the lease lacks")
		assert.Equal(t, 60, b.leasedTokens("proj"))
	})

	t.Run("a small shortfall still takes a whole lease so the next callers find tokens", func(t *testing.T) {
		t.Parallel()
		ledger := &tokenLedger{}
		b := NewBackpressure(ledger.db(), BackpressureConfig{DefaultMaxTokens: 1000, DefaultRefillPerSec: 100, LocalLeaseSize: 10}, true)
		b.addLocalLease("proj", 8)

		b.PrepareLease(context.Background(), "proj", 12)

		assert.Equal(t, []int{10}, ledger.statements())
		assert.Equal(t, 18, b.leasedTokens("proj"))
	})

	t.Run("a want is capped at an eighth of the bucket and at 128 tokens", func(t *testing.T) {
		t.Parallel()
		small := &tokenLedger{}
		bs := NewBackpressure(small.db(), BackpressureConfig{DefaultMaxTokens: 100, DefaultRefillPerSec: 100, LocalLeaseSize: 10}, true)
		bs.PrepareLease(context.Background(), "proj", 500)
		assert.Equal(t, []int{12}, small.statements(), "100 tokens in the bucket: a process holds 12 ahead of its transactions")

		large := &tokenLedger{}
		bl := NewBackpressure(large.db(), BackpressureConfig{DefaultMaxTokens: 100000, DefaultRefillPerSec: 100, LocalLeaseSize: 10}, true)
		bl.PrepareLease(context.Background(), "proj", 500)
		assert.Equal(t, []int{maxPreparedLeaseTokens}, large.statements())
	})

	t.Run("a bucket that cannot give the shortfall gives a lease, and then one token", func(t *testing.T) {
		t.Parallel()
		var asked []int
		b := NewBackpressure(&mockDBTX{
			queryRowFn: func(_ context.Context, _ string, args ...any) pgx.Row {
				n, _ := args[3].(int)
				asked = append(asked, n)
				return &mockRow{scanFn: func(dest ...any) error {
					if n > 4 {
						return pgx.ErrNoRows
					}
					*dest[0].(*int) = 0
					*dest[1].(*int) = 100
					*dest[2].(*int) = 100
					return nil
				}}
			},
		}, BackpressureConfig{DefaultMaxTokens: 1000, DefaultRefillPerSec: 100, LocalLeaseSize: 10}, true)

		b.PrepareLease(context.Background(), "proj", 60)

		assert.Equal(t, []int{60, 10, 1}, asked)
		assert.Equal(t, 1, b.leasedTokens("proj"), "the lease holds what the bucket gave and nothing it did not")
	})
}
