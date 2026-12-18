package scheduler

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// hangingKeysStore counts the searches for lost runs and gives out due keys, each once.
type hangingKeysStore struct {
	mockAutoRotateStore

	searches atomic.Int64
	mu       sync.Mutex
	due      []domain.APIKey
}

func (s *hangingKeysStore) ListStaleRuns(context.Context, time.Duration) ([]domain.JobRun, error) {
	s.searches.Add(1)
	return nil, nil
}

func (s *hangingKeysStore) ClaimAPIKeysDueRotation(_ context.Context, _ store.SystemScope, _ int64, limit int) ([]domain.APIKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := min(limit, len(s.due))
	keys := s.due[:n:n]
	s.due = s.due[n:]
	return keys, nil
}

// hangingRotations is a reaper with due keys whose webhooks never answer, all of one project.
func hangingRotations(due int) (*Reaper, *hangingKeysStore) {
	st := &hangingKeysStore{due: make([]domain.APIKey, due)}
	for i := range st.due {
		st.due[i] = domain.APIKey{
			ID: domain.NewIDString(), ProjectID: "proj-hangs", RotationWebhookURL: "https://203.0.113.10/rotate",
			RotationWebhookSecret: rotationWebhookSecretForTest(),
		}
	}
	r := newSignedAutoRotateReaper(st)
	r.rotationWebhookClient = &http.Client{
		Timeout: 10 * time.Second,
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}),
	}
	return r, st
}

func TestReaperRecovery_DUR375_HangingRotationWebhooksDoNotDelayLostRuns(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r, st := hangingRotations(100)
		recovery := r.Jobs()[0]
		require.Equal(t, "reaper", recovery.Name)

		start := time.Now()
		require.NoError(t, recovery.RunOnce(t.Context()))
		require.NoError(t, recovery.RunOnce(t.Context()))

		require.EqualValues(t, 2, st.searches.Load())
		assert.Zero(t, time.Since(start), "the search for lost runs waits for no endpoint")
		assert.Len(t, st.due, 100, "run recovery rotates no key")
	})
}

func TestAPIKeyRotation_DUR465_APassEndsWithinItsBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r, st := hangingRotations(1000)
		rotation := r.Jobs()[3]
		require.Equal(t, "api_key_rotation", rotation.Name)

		start := time.Now()
		require.NoError(t, rotation.RunOnce(t.Context()))

		assert.LessOrEqual(t, time.Since(start), rotationPassBudget+10*time.Second)
		assert.Len(t, st.due, 1000-6*rotationBatch, "a batch waits for its slowest webhook, not for their sum")
	})
}
