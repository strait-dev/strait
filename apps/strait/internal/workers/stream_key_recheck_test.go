package workers

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

type keyRead struct {
	key *domain.APIKey
	err error
}

// listenAfterGap starts the expiry listener on a subscription that reports one
// reconnect, with reads answered in order (the last one repeats).
func listenAfterGap(t *testing.T, reads ...keyRead) (streamErr chan error, count *atomic.Int64, stop func()) {
	t.Helper()
	count = &atomic.Int64{}
	service := &workerService{
		registry: NewConnectionRegistry(),
		apiKeyByID: func(_ context.Context, projectID, apiKeyID string) (*domain.APIKey, error) {
			assert.Equal(t, "proj-1", projectID, "the read is not scoped to the stream's project")
			assert.Equal(t, "key-1", apiKeyID)
			read := reads[min(int(count.Add(1)), len(reads))-1]
			return read.key, read.err
		},
	}
	reconnected := make(chan struct{}, 1)
	reconnected <- struct{}{}
	sub := pubsub.NewSubscriptionWithGaps(make(chan []byte), reconnected, nil, func() {})
	streamErr = make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	var wg conc.WaitGroup

	service.listenForAPIKeyExpiry(ctx, &wg, streamErr, time.Time{}, false, sub, nil, "key-1", "worker-1", "proj-1")
	return streamErr, count, func() {
		cancel()
		wg.Wait()
	}
}

func awaitStreamEnd(t *testing.T, streamErr <-chan error) error {
	t.Helper()
	select {
	case err := <-streamErr:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("the stream stayed open")
		return nil
	}
}

// TestWRK164_ControlMessagesLostToAGapAreMadeUpFromTheDatabase covers a
// revocation or expiry published while the node had no subscription.
func TestWRK164_ControlMessagesLostToAGapAreMadeUpFromTheDatabase(t *testing.T) {
	t.Parallel()
	past := time.Now().Add(-time.Minute)
	soon := time.Now().Add(1500 * time.Millisecond)
	live := &domain.APIKey{ID: "key-1"}

	for name, tc := range map[string]struct {
		reads []keyRead
		want  error
	}{
		"WRK-164 revoked meanwhile": {[]keyRead{{key: &domain.APIKey{ID: "key-1", RevokedAt: &past}}}, errAPIKeyRevoked},
		"WRK-164 deleted meanwhile": {[]keyRead{{err: store.ErrAPIKeyNotFound}}, errAPIKeyRevoked},
		"WRK-164 expired meanwhile": {[]keyRead{{key: &domain.APIKey{ID: "key-1", ExpiresAt: &past}}}, errAPIKeyExpired},
		"WRK-164 rotation grace ended meanwhile": {
			[]keyRead{{key: &domain.APIKey{ID: "key-1", GraceExpiresAt: &past}}}, errAPIKeyExpired,
		},
		"WRK-164 an expiry set meanwhile applies": {
			[]keyRead{{key: &domain.APIKey{ID: "key-1", GraceExpiresAt: &soon}}}, errAPIKeyExpired,
		},
		"WRK-164 a failed read is repeated": {
			[]keyRead{{err: errors.New("connection refused")}, {key: &domain.APIKey{ID: "key-1", RevokedAt: &past}}},
			errAPIKeyRevoked,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			streamErr, _, stop := listenAfterGap(t, tc.reads...)
			defer stop()

			require.ErrorIs(t, awaitStreamEnd(t, streamErr), tc.want)
		})
	}

	for name, read := range map[string]keyRead{
		"WRK-164 a live key keeps its stream":        {key: live},
		"WRK-164 an unreadable key keeps its stream": {err: errors.New("connection refused")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			streamErr, count, stop := listenAfterGap(t, read)
			defer stop()

			require.Eventually(t, func() bool { return count.Load() > 0 }, 3*time.Second, 10*time.Millisecond)
			assertStreamStaysOpen(t, streamErr)
		})
	}
}
