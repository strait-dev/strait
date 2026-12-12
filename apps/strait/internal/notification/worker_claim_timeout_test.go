package notification

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// lockedClaimStore waits inside the claim as a statement does while another
// node holds a row it must lock: until its context ends.
type lockedClaimStore struct {
	stubNotificationStore

	entered chan struct{}
}

func (s *lockedClaimStore) ClaimPendingNotificationDeliveries(ctx context.Context, _ store.NotificationRoom, _ time.Duration) ([]domain.NotificationDelivery, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// DUR-325: a claim now waits for a row another node holds instead of skipping
// it, so a holder that never lets go must not park the poll loop for good.
func TestDUR325_ANotificationClaimHasADeadline(t *testing.T) {
	t.Parallel()

	st := &lockedClaimStore{entered: make(chan struct{}, 4)}
	w := NewWorker(st, &http.Client{}, httputil.Strict())
	w.claimTimeout = 50 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	w.process(ctx)

	assert.Less(t, time.Since(started), time.Second, "the pass ends when the claim's deadline does")
	assert.Len(t, st.entered, 1, "the claim was made")
}
