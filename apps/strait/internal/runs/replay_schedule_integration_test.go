//go:build integration

package runs_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A replay is a request of its own: it does not say that a schedule started it, so the last run of the schedule and
// the runs listed for it stay those of its times.
func TestTRIG012_AReplayKeepsNoSchedule(t *testing.T) {
	for _, tc := range kindCases() {
		t.Run(string(tc.kind), func(t *testing.T) {
			e := newControlsEnv(t)
			original := tc.make(e, t)
			e.exec(t, `UPDATE runs SET schedule_id = $2, schedule_name = 'nightly' WHERE id = $1`, original, uuid.NewString())
			ended := domain.RunStateDeadLetter
			if tc.kind == domain.RunKindPipeline {
				ended = domain.RunStateFailed
			}
			e.end(t, tc.kind, original, ended)

			replay, err := e.controls.Replay(t.Context(), e.scope, original, fromStart())
			require.NoError(t, err)

			named := `SELECT count(*) FROM runs WHERE id = $1 AND (schedule_id IS NOT NULL OR schedule_name IS NOT NULL)`
			assert.Equal(t, 1, e.count(t, named, original))
			assert.Zero(t, e.count(t, named, replay.RunID))
		})
	}
}
