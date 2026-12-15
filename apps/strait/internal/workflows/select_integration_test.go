//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/workflows"
)

func selectDecision(label, result string) store.WorkflowSelectDecision {
	d := store.WorkflowSelectDecision{Label: label, State: store.StepStateCompleted}
	if result != "" {
		d.Result = json.RawMessage(result)
	}
	return d
}

// TestSelectDecision holds the promises of specs/workflowselect for a select Strait decides: one winner, for ever,
// saved on the row before any call sees it.
func TestSelectDecision(t *testing.T) {
	b := newBranchDB(t)
	ctx := t.Context()

	t.Run("WFL-116 the event comes first: its label and payload are the saved winner", func(t *testing.T) {
		run := b.run(t)
		key := b.wait(t, run, "", "decision", "select")
		d := selectDecision("approved", `{"by":"ana"}`)
		d.Key = key

		decided, err := workflows.DecideSelect(ctx, b.q, run, d)
		require.NoError(t, err)
		assert.True(t, decided)
		row := b.rows(t, run)[key]
		assert.Equal(t, store.StepStateCompleted, row.State)
		assert.Equal(t, "approved", row.DecidedBy)
		assert.JSONEq(t, `{"by":"ana"}`, string(row.Result))
		assert.Equal(t, 1, row.ResolvedSeq, "the reply to the next save carries the decision")
	})

	t.Run("WFL-117 WFL-126 the timeout comes first, and a later event changes nothing", func(t *testing.T) {
		run := b.run(t)
		key := b.wait(t, run, "", "decision", "select")
		timeout := selectDecision("timeout", "")
		timeout.Key, timeout.TimedOut = key, true
		decided, err := workflows.DecideSelect(ctx, b.q, run, timeout)
		require.NoError(t, err)
		require.True(t, decided)

		late := selectDecision("approved", `{"by":"late"}`)
		late.Key = key
		decided, err = workflows.DecideSelect(ctx, b.q, run, late)
		require.NoError(t, err)
		assert.False(t, decided, "the select is decided already")
		row := b.rows(t, run)[key]
		assert.Equal(t, "timeout", row.DecidedBy)
		assert.True(t, row.TimedOut)
		assert.Nil(t, row.Result)
		assert.Equal(t, 1, row.ResolvedSeq, "the late event is not counted as a resolved wait")
	})

	t.Run("WFL-119 a replay after each possible winner reads the saved one, and a loser that fires later changes nothing", func(t *testing.T) {
		for _, winner := range []string{"approved", "timeout", "canceled", "child"} {
			run := b.run(t)
			key := b.wait(t, run, "", "decision", "select")
			d := selectDecision(winner, `"`+winner+`"`)
			d.Key = key
			decided, err := workflows.DecideSelect(ctx, b.q, run, d)
			require.NoError(t, err)
			require.True(t, decided, winner)
			for _, loser := range []string{"approved", "timeout", "canceled", "child"} {
				if loser == winner {
					continue
				}
				d := selectDecision(loser, `"`+loser+`"`)
				d.Key = key
				decided, err := workflows.DecideSelect(ctx, b.q, run, d)
				require.NoError(t, err)
				assert.False(t, decided, "%s after %s", loser, winner)
			}
			for replay := range 2 {
				row := b.rows(t, run)[key]
				assert.Equal(t, winner, row.DecidedBy, "replay %d", replay)
				assert.JSONEq(t, `"`+winner+`"`, string(row.Result), "replay %d", replay)
			}
		}
	})

	t.Run("WFL-122 a child run that ends first gives its output as the winner payload", func(t *testing.T) {
		run := b.run(t)
		key := b.wait(t, run, "", "decision", "select")
		d := selectDecision("refund", `{"refund_id":"re_1","amount":100}`)
		d.Key = key
		decided, err := workflows.DecideSelect(ctx, b.q, run, d)
		require.NoError(t, err)
		require.True(t, decided)
		row := b.rows(t, run)[key]
		assert.Equal(t, "refund", row.DecidedBy)
		assert.JSONEq(t, `{"refund_id":"re_1","amount":100}`, string(row.Result))

		failed := b.run(t)
		key = b.wait(t, failed, "", "decision", "select")
		decided, err = workflows.DecideSelect(ctx, b.q, failed, store.WorkflowSelectDecision{
			Key: key, Label: "refund", State: store.StepStateFailed,
			Error: json.RawMessage(`{"type":"strait.child_failed","message":"the child failed"}`),
		})
		require.NoError(t, err)
		require.True(t, decided)
		row = b.rows(t, failed)[key]
		assert.Equal(t, store.StepStateFailed, row.State, "a child that fails decides the select with its error")
		assert.Equal(t, "strait.child_failed", errorType(t, row))
	})

	t.Run("WFL-118 an event and a timer at the same instant give exactly one winner, the first one saved", func(t *testing.T) {
		for round := range 20 {
			run := b.run(t)
			key := b.wait(t, run, "", "decision", "select")
			won := make([]bool, 2)
			_, err := tick.RunAll(ctx, tick.NoLimit, func(_ context.Context, g *tick.Group) (tick.None, error) {
				for i, label := range []string{"approved", "timeout"} {
					g.Go(label, func(ctx context.Context) (tick.None, error) {
						// The caller of a decision holds the run, as every wake does.
						return tick.None{}, b.q.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
							if _, err := tx.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR NO KEY UPDATE`, run); err != nil {
								return err
							}
							d := selectDecision(label, `"`+label+`"`)
							d.Key = key
							var err error
							won[i], err = store.New(tx).DecideWorkflowSelect(ctx, run, d)
							return err
						})
					})
				}
				return tick.None{}, nil
			})
			require.NoError(t, err)
			require.NotEqual(t, won[0], won[1], "round %d: exactly one decision is taken", round)
			winner := "approved"
			if won[1] {
				winner = "timeout"
			}
			row := b.rows(t, run)[key]
			assert.Equal(t, winner, row.DecidedBy, "round %d", round)
			assert.JSONEq(t, `"`+winner+`"`, string(row.Result), "round %d: the result is the winner's own", round)
		}
	})

	t.Run("a decision of a row that is no open select changes nothing", func(t *testing.T) {
		run := b.run(t)
		key := b.wait(t, run, "", "nap", "sleep")
		d := selectDecision("approved", `1`)
		d.Key = key
		decided, err := workflows.DecideSelect(ctx, b.q, run, d)
		require.NoError(t, err)
		assert.False(t, decided)
		assert.Equal(t, store.StepStateWaiting, b.rows(t, run)[key].State)
	})
}
