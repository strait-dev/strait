package usage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBudgetErrors(t *testing.T) {
	t.Parallel()

	t.Run("USE-116 each budget error matches only its own sentinel and lists every budget", func(t *testing.T) {
		t.Parallel()
		exhausted := NewBudgetExhausted("budget_exhausted", "b1", "b2")
		held := NewBudgetHeld("hold_for_review", "b3")
		invalid := NewBudgetInvalid("on_breach must be block, hold, or warn")

		require.ErrorIs(t, exhausted, ErrBudgetExhausted)
		require.ErrorIs(t, held, ErrBudgetHeld)
		require.ErrorIs(t, invalid, ErrBudgetInvalid)
		require.NotErrorIs(t, exhausted, ErrBudgetHeld)
		require.NotErrorIs(t, held, ErrBudgetInvalid)
		require.NotErrorIs(t, invalid, ErrBudgetExhausted)
		assert.Equal(t, CodeBudgetExhausted, exhausted.Code())
		assert.Equal(t, CodeBudgetHeld, held.Code())
		assert.Equal(t, CodeBudgetInvalid, invalid.Code())
		assert.Contains(t, exhausted.Error(), "b1, b2")
		assert.Equal(t, []string{"b1", "b2"}, exhausted.BudgetIDs)
	})
}
