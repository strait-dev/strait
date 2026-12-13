//go:build integration

package runs_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestDebounceSlot(t *testing.T) {
	t.Run("RUNS-051 triggers without a debounce key share one pending slot", func(t *testing.T) {
		ctx := context.Background()
		env := newIntegrationEnv(t)
		job := env.job(t, "proj-runs-051")

		for _, payload := range []string{`{"n":1}`, `{"n":2}`, `{"n":3}`} {
			require.NoError(t, env.store.UpsertDebouncePending(ctx, &domain.DebouncePending{
				JobID:       job.ID,
				ProjectID:   job.ProjectID,
				Payload:     json.RawMessage(payload),
				TriggeredBy: domain.TriggerDebounce,
				FireAt:      time.Now().UTC().Add(time.Minute),
			}))
		}

		assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM debounce_pending WHERE job_id = $1`, job.ID))
		assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM debounce_pending WHERE job_id = $1 AND payload = '{"n":3}'::jsonb`, job.ID),
			"the newest trigger wins the slot")
	})
}
