package usage

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTypedErrors(t *testing.T) {
	t.Parallel()

	t.Run("USE-116 ErrOverLimit matches its sentinel through wrapping", func(t *testing.T) {
		t.Parallel()
		err := fmt.Errorf("trigger run: %w", &OverLimitError{ProjectID: "p", Kind: "jobs", Limit: 3, Used: 3})
		require.ErrorIs(t, err, ErrOverLimit)
		var over *OverLimitError
		require.ErrorAs(t, err, &over)
		assert.Equal(t, CodeLimitExceeded, over.Code())
		require.NotErrorIs(t, err, ErrServiceDegraded)
		assert.NotContains(t, err.Error(), "resets at", "a counted resource has no reset time")
	})

	t.Run("USE-116 the message names the reset time when there is one", func(t *testing.T) {
		t.Parallel()
		err := &OverLimitError{ProjectID: "p", Kind: "runs_per_day", Limit: 1, Used: 1, ResetAt: time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)}
		assert.Contains(t, err.Error(), "2026-12-11T00:00:00Z")
	})

	t.Run("USE-116 ServiceDegraded matches its sentinel and unwraps to the cause", func(t *testing.T) {
		t.Parallel()
		cause := errors.New("pool closed")
		err := fmt.Errorf("admit: %w", degraded("read usage", cause))
		require.ErrorIs(t, err, ErrServiceDegraded)
		require.ErrorIs(t, err, cause)
		var deg *DegradedError
		require.ErrorAs(t, err, &deg)
		assert.Equal(t, CodeServiceDegraded, deg.Code())
		assert.Equal(t, "usage service degraded: read usage", (&DegradedError{Op: "read usage"}).Error())
	})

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

	t.Run("USE-116 the five typed errors are distinct", func(t *testing.T) {
		t.Parallel()
		all := []error{ErrOverLimit, ErrServiceDegraded, ErrBudgetExhausted, ErrBudgetHeld, ErrBudgetInvalid}
		for i, a := range all {
			for j, b := range all {
				if i != j {
					require.NotErrorIs(t, a, b)
				}
			}
		}
	})

	t.Run("USE-127 a config error names the key", func(t *testing.T) {
		t.Parallel()
		err := &ConfigError{Key: "default.jobs", Message: "must be greater than zero"}
		assert.Contains(t, err.Error(), "default.jobs")
	})
}

func TestMeters(t *testing.T) {
	t.Parallel()

	t.Run("USE-001 the five meters have units and parse back", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, []Meter{MeterRuns, MeterTurns, MeterActions, MeterComputeCost, MeterTokenCost}, Meters())
		for _, m := range Meters() {
			parsed, err := ParseMeter(string(m))
			require.NoError(t, err)
			assert.Equal(t, m, parsed)
			assert.NotEmpty(t, m.Unit())
		}
		_, err := ParseMeter("bandwidth")
		require.Error(t, err)
		assert.Equal(t, "microusd", MeterTokenCost.Unit())
	})

	t.Run("USE-016 windows are UTC calendar days and months with an exclusive end", func(t *testing.T) {
		t.Parallel()
		at := time.Date(2026, time.February, 28, 23, 59, 59, 0, time.UTC)
		day := WindowAt(PeriodDay, at)
		assert.Equal(t, time.Date(2026, time.February, 28, 0, 0, 0, 0, time.UTC), day.Start)
		assert.Equal(t, time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC), day.End)
		month := WindowAt(PeriodMonth, at)
		assert.Equal(t, time.Date(2026, time.February, 1, 0, 0, 0, 0, time.UTC), month.Start)
		assert.Equal(t, time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC), month.End)
	})
}
