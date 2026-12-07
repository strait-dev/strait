//go:build integration

package usage_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// outboxPayloads returns the payloads of the project's outbox events on topic, oldest first.
func outboxPayloads(t *testing.T, project, topic string) []map[string]any {
	t.Helper()
	rows, err := testDB.Pool.Query(t.Context(),
		`SELECT payload FROM event_outbox WHERE project_id = $1 AND topic = $2 ORDER BY seq`, project, topic)
	require.NoError(t, err)
	raw, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(t, err)
	out := make([]map[string]any, len(raw))
	for i, body := range raw {
		require.NoError(t, json.Unmarshal(body, &out[i]))
	}
	return out
}

func TestMeterEvents(t *testing.T) {
	ctx := t.Context()
	at := time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return at }

	t.Run("USE-122 a meter change publishes one event with the project, meter, and amount", func(t *testing.T) {
		project := newProject()
		svc := newService(t, "", clock)
		require.NoError(t, inTx(t, func(tx pgx.Tx) error { return svc.Record(ctx, tx, project, usage.MeterComputeCost, 25) }))

		assert.Equal(t, []map[string]any{{
			"project_id": project, "meter": "compute_cost", "amount": float64(25), "unit": "microusd", "day": "2026-12-10",
		}}, outboxPayloads(t, project, domain.TopicUsageRecorded))
	})

	t.Run("USE-122 a rolled back change publishes nothing", func(t *testing.T) {
		project := newProject()
		svc := newService(t, "", clock)
		failed := errors.New("later step failed")
		require.ErrorIs(t, inTx(t, func(tx pgx.Tx) error {
			if err := svc.Record(ctx, tx, project, usage.MeterRuns, 1); err != nil {
				return err
			}
			return failed
		}), failed)
		assert.Empty(t, outboxPayloads(t, project, domain.TopicUsageRecorded))
	})
}

func TestLimitReachedEvents(t *testing.T) {
	ctx := t.Context()
	at := time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return at }
	admit := func(t *testing.T, svc *usage.Service, project string) error {
		t.Helper()
		return inTx(t, func(tx pgx.Tx) error {
			_, err := svc.Admit(ctx, tx, project, usage.MeterRuns, 1)
			return err
		})
	}

	t.Run("USE-118 the use that reaches a limit publishes one event and refusals publish none", func(t *testing.T) {
		project := newProject()
		svc := newService(t, `{"default":{"runs_per_day":2}}`, clock)
		require.NoError(t, admit(t, svc, project))
		assert.Empty(t, outboxPayloads(t, project, domain.TopicUsageLimitReached))
		require.NoError(t, admit(t, svc, project))
		require.Error(t, admit(t, svc, project))
		require.Error(t, admit(t, svc, project))

		assert.Equal(t, []map[string]any{{
			"project_id": project, "limit_key": "runs_per_day", "limit": float64(2), "window": "2026-12-10",
		}}, outboxPayloads(t, project, domain.TopicUsageLimitReached))
	})

	t.Run("USE-118 a rolled back use publishes no limit event", func(t *testing.T) {
		project := newProject()
		svc := newService(t, `{"default":{"runs_per_day":1}}`, clock)
		failed := errors.New("run insert failed")
		require.ErrorIs(t, inTx(t, func(tx pgx.Tx) error {
			if _, err := svc.Admit(ctx, tx, project, usage.MeterRuns, 1); err != nil {
				return err
			}
			return failed
		}), failed)
		assert.Empty(t, outboxPayloads(t, project, domain.TopicUsageLimitReached))
	})
}

func TestBudgetBreachedEvents(t *testing.T) {
	ctx := t.Context()

	t.Run("USE-118 a breached budget publishes one event per period", func(t *testing.T) {
		f := newBudgetFixture(t)
		budget := f.projectBudget(t, domain.CostPeriodDay, 0, domain.CostBudgetBlock)
		budgets := usage.NewBudgets(usage.NewPGBudgetStore(store.New(testDB.Pool)), nil)

		require.ErrorIs(t, budgets.Admit(ctx, f.claim(t)), usage.ErrBudgetExhausted)
		require.ErrorIs(t, budgets.Admit(ctx, f.claim(t)), usage.ErrBudgetExhausted)

		events := outboxPayloads(t, f.project, domain.TopicBudgetBreached)
		require.Len(t, events, 1)
		assert.Equal(t, budget.ID, events[0]["budget_id"])
		assert.Equal(t, "block", events[0]["on_breach"])
	})

	t.Run("USE-118 a rolled back announcement publishes nothing and can be made again", func(t *testing.T) {
		f := newBudgetFixture(t)
		budget := f.projectBudget(t, domain.CostPeriodDay, 10, domain.CostBudgetWarn)
		breach := domain.CostBreach{Budget: budget, PeriodKey: "2026-12-10:10", ProjectID: f.project, SpentMicroUSD: 10}
		failed := errors.New("later step failed")
		require.ErrorIs(t, inTx(t, func(tx pgx.Tx) error {
			if _, err := store.New(tx).AnnounceCostBreach(ctx, f.scope, breach); err != nil {
				return err
			}
			return failed
		}), failed)
		assert.Empty(t, outboxPayloads(t, f.project, domain.TopicBudgetBreached))

		first, err := store.New(testDB.Pool).AnnounceCostBreach(ctx, f.scope, breach)
		require.NoError(t, err)
		assert.True(t, first)
		assert.Len(t, outboxPayloads(t, f.project, domain.TopicBudgetBreached), 1)
	})
}
