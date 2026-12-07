package worker

import (
	"testing"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPCallRunTokenExpiry(t *testing.T) {
	t.Parallel()

	const jobTimeout = 30 * time.Second

	for name, tc := range map[string]struct {
		runTimeoutIn, startDeadlineIn time.Duration
		want                          time.Duration
	}{
		"ACC-Q10 the run timeout plus a margin":      {runTimeoutIn: 24 * time.Hour, want: 24*time.Hour + time.Minute},
		"ACC-Q10 the job timeout without one":        {want: jobTimeout + time.Minute},
		"ACC-Q10 a near start deadline is not it":    {startDeadlineIn: time.Second, want: jobTimeout + time.Minute},
		"ACC-Q10 a far start deadline is not it":     {startDeadlineIn: 24 * time.Hour, want: jobTimeout + time.Minute},
		"ACC-Q10 a run timeout inside the job's own": {runTimeoutIn: 5 * time.Second, want: 5*time.Second + time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var run domain.JobRun
			if tc.runTimeoutIn > 0 {
				run.DeadlineAt = new(time.Now().Add(tc.runTimeoutIn))
			}
			if tc.startDeadlineIn > 0 {
				run.ExpiresAt = new(time.Now().Add(tc.startDeadlineIn))
			}
			executor := &Executor{jwtSigningKey: testRunTokenKey}
			job := &domain.Job{ID: "job-1", TimeoutSecs: int(jobTimeout / time.Second)}
			run.ID, run.JobID, run.Attempt, run.ClaimGeneration = "run-1", job.ID, 1, 1

			target, _, err := executor.httpCall("https://example.com", job, &run, nil)
			require.NoError(t, err)

			metered, ok := target.(meteredTarget)
			require.True(t, ok)
			call, ok := metered.next.(*dispatch.HTTPTarget)
			require.True(t, ok)
			assert.WithinDuration(t, time.Now().Add(tc.want), call.RunTokenExpiresAt, 2*time.Second)
		})
	}
}
