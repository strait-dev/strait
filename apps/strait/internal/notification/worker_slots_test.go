package notification

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// queueStore hands out pending deliveries as the table does and records when
// each one was finished.
type queueStore struct {
	stubNotificationStore

	mu       sync.Mutex
	pending  []domain.NotificationDelivery
	most     int // the most rows leased and not finished at one time
	leased   int
	finished map[string]time.Time
}

func (s *queueStore) ClaimPendingNotificationDeliveries(_ context.Context, limit int, _ time.Duration) ([]domain.NotificationDelivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := min(limit, len(s.pending))
	out := s.pending[:n:n]
	s.pending = s.pending[n:]
	s.leased += n
	s.most = max(s.most, s.leased)
	return out, nil
}

func (s *queueStore) GetNotificationChannel(_ context.Context, id, projectID string) (*domain.NotificationChannel, error) {
	return &domain.NotificationChannel{ID: id, ProjectID: projectID, ChannelType: "fake", Enabled: true}, nil
}

func (s *queueStore) UpdateClaimedNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leased--
	s.finished[d.ID] = time.Now()
	return true, nil
}

func (s *queueStore) add(ids ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		s.pending = append(s.pending, domain.NotificationDelivery{ID: id, ChannelID: "c1", ProjectID: "p1", MaxAttempts: 3})
	}
}

func (s *queueStore) finishedAfter(start time.Time, id string) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	at, ok := s.finished[id]
	if !ok {
		return -1
	}
	return at.Sub(start)
}

// process claims and sends until nothing is waiting.
func (w *Worker) process(ctx context.Context) {
	sends := newSendSlots(w)
	defer sends.wait()
	for {
		sends.fill(ctx, ctx)
		if sends.inFlight == 0 {
			return
		}
		for sends.inFlight > 0 {
			<-sends.finished
			sends.inFlight--
		}
	}
}

// slowSender takes ten seconds over the delivery "slow" and none over another.
type slowSender struct{}

func (slowSender) Send(_ context.Context, _ *domain.NotificationChannel, d *domain.NotificationDelivery) error {
	if d.ID == "slow" {
		time.Sleep(10 * time.Second)
	}
	return nil
}

func TestEVT340_NotificationsDoNotWait(t *testing.T) {
	t.Parallel()

	t.Run("EVT-340 a slow receiver holds one slot and nobody else", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			st := &queueStore{finished: map[string]time.Time{}}
			st.add("slow")
			for range 40 {
				st.add("quick")
			}
			st.add("last")
			w := NewWorker(st, &http.Client{}, httputil.Strict())
			w.RegisterSender("fake", slowSender{})
			start := time.Now()
			w.Start(t.Context())
			time.Sleep(12 * time.Second)
			w.Stop()

			last := st.finishedAfter(start, "last")
			t.Logf("the last quick delivery was sent after %s", last)
			assert.GreaterOrEqual(t, last, time.Duration(0))
			assert.Less(t, last, time.Second)
			assert.Equal(t, 10*time.Second, st.finishedAfter(start, "slow"))
			assert.Equal(t, notificationWorkerConcurrent, st.most, "no more is leased than is being sent")
		})
	})

	t.Run("EVT-340 a delivery committed after a pass is sent at once", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			st := &queueStore{finished: map[string]time.Time{}}
			w := NewWorker(st, &http.Client{}, httputil.Strict())
			w.RegisterSender("fake", slowSender{})
			w.Start(t.Context())
			time.Sleep(time.Second)
			committed := time.Now()
			st.add("new")
			w.Wake()
			time.Sleep(time.Minute)
			w.Stop()

			waited := st.finishedAfter(committed, "new")
			t.Logf("the delivery was sent %s after its commit", waited)
			assert.GreaterOrEqual(t, waited, time.Duration(0))
			assert.Less(t, waited, time.Second)
		})
	})

	t.Run("EVT-340 a send that panics frees its slot", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			st := &queueStore{finished: map[string]time.Time{}}
			for range 2 * notificationWorkerConcurrent {
				st.add("broken")
			}
			st.add("last")
			w := NewWorker(st, &http.Client{}, httputil.Strict())
			w.RegisterSender("fake", ChannelSenderFunc(func(_ context.Context, _ *domain.NotificationChannel, d *domain.NotificationDelivery) error {
				if d.ID == "broken" {
					panic("sender panicked")
				}
				return nil
			}))
			start := time.Now()
			w.Start(t.Context())
			time.Sleep(time.Second)
			w.Stop()

			assert.GreaterOrEqual(t, st.finishedAfter(start, "last"), time.Duration(0))
		})
	})
}
