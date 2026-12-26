//go:build integration

package workflows

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// WFL-282: a registration moves a code version to another address while a call to the old address runs. The answer of
// that call still counts for the run, and the next call of the run goes to the new address.
func TestWFL282_AVersionMovesToAnotherAddressDuringACall(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		outcome *Outcome
		to      domain.RunStateName
	}{
		"WFL-282 the old call completes the run": {
			&Outcome{Protocol: ProtocolVersion, Outcome: OutcomeCompleted, Met: new(1), Output: json.RawMessage(`{"ok":true}`)},
			domain.RunStateCompleted,
		},
		"WFL-282 the old call asks for another": {
			&Outcome{Protocol: ProtocolVersion, Outcome: OutcomeContinue, Met: new(1)}, domain.RunStateQueued,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newRegisterWorld(t)
			ctx := context.Background()
			address := func(runID string) string {
				secrets, err := w.queries.OpenWorkflowEndpoint(ctx, w.scope, w.callOf(t, runID).EndpointID)
				require.NoError(t, err)
				return secrets.URL
			}
			w.register(t, registration("v1"))
			run, _ := w.trigger(t, &TriggerRequest{Slug: "order"})
			claim := w.holdRun(t, run.ID)
			running := w.callOf(t, run.ID)
			require.Equal(t, registration("v1").URL, address(run.ID))

			moved := registration("v1")
			moved.URL, moved.MayChangeTargets = "https://elsewhere.example.com/strait", true
			w.register(t, moved)
			w.saveStep(t, run.ID, claim, "a")
			move, err := w.engine(t).End(ctx, w.scope, running, CallEnd{Outcome: test.outcome})
			require.NoError(t, err)
			assert.Equal(t, test.to, move.To)
			var state string
			require.NoError(t, w.pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, run.ID).Scan(&state))
			assert.Equal(t, string(test.to), state)

			if test.to == domain.RunStateQueued {
				w.holdRun(t, run.ID)
				assert.Equal(t, moved.URL, address(run.ID), "the next call goes to the new address")
			}
		})
	}
}
