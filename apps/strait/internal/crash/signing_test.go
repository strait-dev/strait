//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// signingSecret is a job's endpoint signing secret; the API requires at least
// 16 characters.
const signingSecret = "crash-signing-secret-0123456789"

// TestJobDispatchIsSignedFromJobCache runs several runs of one job that has an
// endpoint signing secret, one after the other, and checks that every call
// carries the signature. The first run loads the job from the database; the
// later ones can be served from the job cache, which must keep the secret.
func TestJobDispatchIsSignedFromJobCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	s := Start(t, Config{})
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "signed"}, JobOptions{
		Fields: map[string]any{"endpoint_signing_secret": signingSecret},
	})
	require.NoError(t, err)

	const runs = 4
	for i := range runs {
		_, err := s.TriggerRun(ctx, jobID, fmt.Sprintf("signed-%d", i))
		require.NoError(t, err)
		rep, err := s.WaitFinished(ctx, nil, time.Minute)
		require.NoError(t, err)
		require.Empty(t, rep.Problems(), rep.String())
	}

	t.Run("the first call is signed", func(t *testing.T) {
		calls := s.Endpoint.Calls()
		require.NotEmpty(t, calls)
		assert.True(t, calls[0].Signed, "the call that loaded the job from the database is unsigned")
	})

	t.Run("every call is signed, including those served from the job cache", func(t *testing.T) {
		unsigned := 0
		for _, c := range s.Endpoint.Calls() {
			if !c.Signed {
				unsigned++
			}
		}
		assert.Zero(t, unsigned, "calls sent without a signature, of %d", len(s.Endpoint.Calls()))
	})
}
