package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dueRunTable stands for the runs table: the times runs are due at, counted from start.
type dueRunTable struct {
	mu       sync.Mutex
	start    time.Time
	due      []time.Duration
	released []time.Duration
	looks    int
}

func newDueRunTable(due ...time.Duration) *dueRunTable {
	return &dueRunTable{start: time.Now(), due: due}
}

func (d *dueRunTable) store() *mockPollerStore {
	return &mockPollerStore{
		activateDueRunsFn: func(_ context.Context, limit int) (int64, error) {
			d.mu.Lock()
			defer d.mu.Unlock()
			var n int64
			for len(d.due) > 0 && n < int64(limit) && time.Since(d.start) >= d.due[0] {
				d.released = append(d.released, time.Since(d.start))
				d.due = d.due[1:]
				n++
			}
			return n, nil
		},
		nextRunDelayFn: func(context.Context) (time.Duration, bool, error) {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.looks++
			if len(d.due) == 0 {
				return 0, false, nil
			}
			return d.due[0] - time.Since(d.start), true, nil
		},
	}
}

// add stores one more due time while the poller runs.
func (d *dueRunTable) add(due time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.due = append(d.due, due)
}

// fakeSession is a leader session whose wake and loss the test decides.
type fakeSession struct {
	wake   chan struct{}
	lost   chan struct{}
	closed bool
}

func newFakeSession() *fakeSession {
	return &fakeSession{wake: make(chan struct{}, 1), lost: make(chan struct{})}
}

var errSessionLost = errors.New("session is gone")

func (s *fakeSession) Keepalive(context.Context) error {
	select {
	case <-s.lost:
		return errSessionLost
	default:
		return nil
	}
}

func (s *fakeSession) Wait(ctx context.Context, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.lost:
		return errSessionLost
	case <-s.wake:
	case <-timer.C:
	}
	return nil
}

func (s *fakeSession) Close(context.Context) error {
	s.closed = true
	return nil
}

func leadWith(session DueRunSession) DueRunLead {
	return func(context.Context) (DueRunSession, bool, error) { return session, true, nil }
}

func runPoller(p *DelayedPoller, span time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()
	time.Sleep(span)
	cancel()
	<-done
}

func TestTRIG121_DelayedPollerSleepsUntilTheNextRunIsDue(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-121 the leader releases when the next run is due and looks at least once an interval", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			table := newDueRunTable(300*time.Millisecond, 1700*time.Millisecond)
			session := newFakeSession()
			runPoller(NewDelayedPoller(table.store(), slog.Default(), time.Second).WithLead(leadWith(session)), 3*time.Second)

			assert.Equal(t, []time.Duration{300 * time.Millisecond, 1700 * time.Millisecond}, table.released)
			assert.Equal(t, 7, table.looks, "at start, 0.3 s and after it, 1.325 s, 1.7 s and after it, 2.725 s")
			assert.True(t, session.closed)
		})
	})

	t.Run("TRIG-121 a run made due sooner wakes the leader before its sleep ends", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			table := newDueRunTable()
			session := newFakeSession()
			time.AfterFunc(100*time.Millisecond, func() {
				table.add(250 * time.Millisecond)
				session.wake <- struct{}{}
			})
			runPoller(NewDelayedPoller(table.store(), slog.Default(), time.Second).WithLead(leadWith(session)), 2*time.Second)

			assert.Equal(t, []time.Duration{250 * time.Millisecond}, table.released)
		})
	})

	t.Run("TRIG-121 a run whose wake was lost is released within an interval", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			table := newDueRunTable()
			time.AfterFunc(100*time.Millisecond, func() { table.add(250 * time.Millisecond) })
			runPoller(NewDelayedPoller(table.store(), slog.Default(), time.Second).WithLead(leadWith(newFakeSession())), 2*time.Second)

			assert.Equal(t, []time.Duration{time.Second}, table.released)
		})
	})

	t.Run("TRIG-121 a stream of wakes is taken in groups", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			table := newDueRunTable()
			session := newFakeSession()
			close(session.wake)
			runPoller(NewDelayedPoller(table.store(), slog.Default(), time.Second).WithLead(leadWith(session)), time.Second-time.Millisecond)

			assert.Equal(t, int(time.Second/minJobWait), table.looks)
		})
	})

	t.Run("TRIG-121 a backlog is taken batch after batch with no pause", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			table := newDueRunTable(make([]time.Duration, 41)...)
			poller := NewDelayedPoller(table.store(), slog.Default(), time.Second).WithBatchLimit(2).WithLead(leadWith(newFakeSession()))
			runPoller(poller, minJobWait)

			assert.Empty(t, table.due)
			assert.Equal(t, time.Duration(0), table.released[40])
		})
	})

	t.Run("TRIG-121 after a release or a look that failed it waits an interval", func(t *testing.T) {
		t.Parallel()
		for name, failing := range map[string]string{"a release": "release", "a look": "look"} {
			synctest.Test(t, func(t *testing.T) {
				tries := 0
				fail := func(step string) error {
					if step != failing {
						return nil
					}
					tries++
					return errors.New("database is away")
				}
				st := &mockPollerStore{
					activateDueRunsFn: func(context.Context, int) (int64, error) { return 0, fail("release") },
					nextRunDelayFn:    func(context.Context) (time.Duration, bool, error) { return -time.Minute, true, fail("look") },
				}
				runPoller(NewDelayedPoller(st, slog.Default(), time.Second).WithLead(leadWith(newFakeSession())), 2*time.Second+time.Millisecond)

				assert.Equal(t, 3, tries, name)
			})
		}
	})

	t.Run("TRIG-121 a run due but held by another process does not make the leader spin", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			tries := 0
			st := &mockPollerStore{
				activateDueRunsFn: func(context.Context, int) (int64, error) { tries++; return 0, nil },
				nextRunDelayFn:    func(context.Context) (time.Duration, bool, error) { return 0, true, nil },
			}
			runPoller(NewDelayedPoller(st, slog.Default(), time.Second).WithLead(leadWith(newFakeSession())), time.Second-time.Millisecond)

			assert.Equal(t, int(time.Second/minJobWait), tries)
		})
	})
}

func TestTRIG034_DueRunLeadership(t *testing.T) {
	t.Parallel()
	follow := func(context.Context) (DueRunSession, bool, error) { return nil, false, nil }

	t.Run("TRIG-034 a process that does not lead leaves due runs to the leader", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			table := newDueRunTable(1500 * time.Millisecond)
			runPoller(NewDelayedPoller(table.store(), slog.Default(), time.Second).WithLead(follow), 2400*time.Millisecond)

			assert.Empty(t, table.released)
		})
	})

	t.Run("TRIG-034 a process that does not lead releases what a frozen leader left for an interval", func(t *testing.T) {
		t.Parallel()
		for name, lead := range map[string]DueRunLead{
			"another leads": follow,
			"the session URL does not answer": func(context.Context) (DueRunSession, bool, error) {
				return nil, false, errors.New("connection refused")
			},
			"it has no session URL": nil,
		} {
			synctest.Test(t, func(t *testing.T) {
				table := newDueRunTable(500 * time.Millisecond)
				runPoller(NewDelayedPoller(table.store(), slog.Default(), time.Second).WithLead(lead), 3*time.Second)

				assert.Equal(t, []time.Duration{2 * time.Second}, table.released, name)
			})
		}
	})

	t.Run("TRIG-034 a leader that lost its session stops, closes it and asks again", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			first, second := newFakeSession(), newFakeSession()
			sessions := []*fakeSession{first, second}
			asked := 0
			lead := func(context.Context) (DueRunSession, bool, error) {
				session := sessions[asked]
				asked++
				return session, true, nil
			}
			time.AfterFunc(1500*time.Millisecond, func() { close(first.lost) })
			table := newDueRunTable(2600 * time.Millisecond)
			runPoller(NewDelayedPoller(table.store(), slog.Default(), time.Second).WithLead(lead), 3*time.Second)

			assert.True(t, first.closed)
			assert.Equal(t, 2, asked)
			assert.Equal(t, []time.Duration{2600 * time.Millisecond}, table.released)
		})
	})

	t.Run("TRIG-034 a short interval does not ask to lead more often", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			asked := 0
			lead := func(context.Context) (DueRunSession, bool, error) { asked++; return nil, false, nil }
			runPoller(NewDelayedPoller(newDueRunTable().store(), slog.Default(), 100*time.Millisecond).WithLead(lead), 2500*time.Millisecond)

			assert.Equal(t, 3, asked)
		})
	})
}

func TestDelayedPoller_UsesPromoterWhenConfigured(t *testing.T) {
	t.Parallel()
	due := func(context.Context) (time.Duration, bool, error) { return 0, true, nil }
	fromStore, fromPromoter := 0, 0
	st := &mockPollerStore{nextRunDelayFn: due, activateDueRunsFn: func(context.Context, int) (int64, error) { fromStore++; return 0, nil }}
	promoter := &mockPollerStore{activateDueRunsFn: func(_ context.Context, limit int) (int64, error) {
		assert.Equal(t, 4, limit)
		fromPromoter++
		return 0, nil
	}}

	NewDelayedPoller(st, slog.Default(), time.Second).WithPromoter(promoter).WithBatchLimit(4).look(context.Background(), 0)

	assert.Equal(t, 1, fromPromoter)
	assert.Zero(t, fromStore)
}

func TestDelayedPoller_ClampsUnsafeDefaults(t *testing.T) {
	t.Parallel()
	for _, interval := range []time.Duration{0, -time.Second, time.Hour} {
		p := NewDelayedPoller(&mockPollerStore{}, nil, interval)
		assert.Equal(t, time.Second, p.interval, "a longer sleep than the wake horizon assumes could miss a run")
		require.NotNil(t, p.logger)
		assert.Equal(t, defaultDelayedPollerBatchLimit, p.batchLimit)
	}
}
