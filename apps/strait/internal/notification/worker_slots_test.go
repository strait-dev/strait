package notification

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// queueStore hands out pending deliveries as the table does and records when
// each one was finished.
type queueStore struct {
	stubNotificationStore

	mu       sync.Mutex
	pending  []domain.NotificationDelivery
	most     int            // the most rows leased and not finished at one time
	mostOf   map[string]int // the same, by channel
	leased   map[string]int
	finished map[string]time.Time
}

func (s *queueStore) ClaimPendingNotificationDeliveries(_ context.Context, room store.NotificationRoom, _ time.Duration) ([]domain.NotificationDelivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.leased == nil {
		s.leased, s.mostOf = map[string]int{}, map[string]int{}
	}
	taken := maps.Clone(room.Sending)
	if taken == nil {
		taken = map[string]int{}
	}
	var out, left []domain.NotificationDelivery
	for i := range s.pending {
		d := s.pending[i]
		if len(out) == room.Total || room.PerChannel > 0 && taken[d.ChannelID] >= room.PerChannel {
			left = append(left, d)
			continue
		}
		taken[d.ChannelID]++
		s.leased[d.ChannelID]++
		s.mostOf[d.ChannelID] = max(s.mostOf[d.ChannelID], s.leased[d.ChannelID])
		out = append(out, d)
	}
	s.pending = left
	s.most = max(s.most, lo.Sum(lo.Values(s.leased)))
	return out, nil
}

func (s *queueStore) GetNotificationChannel(_ context.Context, id, projectID string) (*domain.NotificationChannel, error) {
	return &domain.NotificationChannel{ID: id, ProjectID: projectID, ChannelType: "fake", Enabled: true}, nil
}

func (s *queueStore) UpdateClaimedNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leased[d.ChannelID]--
	s.finished[d.ID] = time.Now()
	return true, nil
}

func (s *queueStore) add(ids ...string) { s.addTo("c1", ids...) }

func (s *queueStore) addTo(channelID string, ids ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		s.pending = append(s.pending, domain.NotificationDelivery{ID: id, ChannelID: channelID, ProjectID: "p1", MaxAttempts: 3})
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
	defer sends.wait(ctx)
	for {
		sends.fill(ctx, ctx)
		if sends.inFlight == 0 {
			return
		}
		for sends.inFlight > 0 {
			sends.end(<-sends.finished)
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
			for i := range 40 {
				st.addTo(fmt.Sprintf("quick-%d", i%5), "quick")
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

	t.Run("EVT-350 a channel that hangs holds two slots and delays no other channel", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			st := &queueStore{finished: map[string]time.Time{}}
			for range 40 {
				st.addTo("hanging", "slow")
			}
			st.addTo("quick", "behind the backlog")
			w := NewWorker(st, &http.Client{}, httputil.Strict())
			w.RegisterSender("fake", slowSender{})
			start := time.Now()
			w.Start(t.Context())
			time.Sleep(time.Second)
			st.addTo("quick", "while it hangs")
			w.Wake()
			time.Sleep(time.Second)

			for _, id := range []string{"behind the backlog", "while it hangs"} {
				sent := st.finishedAfter(start, id)
				assert.GreaterOrEqual(t, sent, time.Duration(0), id)
				assert.LessOrEqual(t, sent, time.Second, id)
			}
			w.Stop()
			assert.Equal(t, channelConcurrent, st.mostOf["hanging"], "no more is leased than is being sent")
		})
	})

	// The backlog is claimed as each of its sends ends, not at the next poll.
	t.Run("EVT-350 a channel at its limit takes its next delivery when one ends", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			st := &queueStore{finished: map[string]time.Time{}}
			for range 2 * channelConcurrent {
				st.add("slow")
			}
			st.add("last")
			w := NewWorker(st, &http.Client{}, httputil.Strict())
			w.interval = time.Hour
			w.RegisterSender("fake", slowSender{})
			start := time.Now()
			w.Start(t.Context())
			time.Sleep(time.Minute)
			w.Stop()

			assert.Equal(t, 20*time.Second, st.finishedAfter(start, "last"))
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
