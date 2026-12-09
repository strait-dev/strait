package queue

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// halfOpenConn takes LISTEN, then goes silent: no notification arrives and a
// statement never answers, as a connection does after its peer vanished
// without a reset.
type halfOpenConn struct {
	pingErr   error
	pings     atomic.Int64
	listens   atomic.Int64
	closed    chan struct{}
	notifyCh  chan *pgconn.Notification
	pingBlock bool
}

func newHalfOpenConn() *halfOpenConn {
	return &halfOpenConn{closed: make(chan struct{}), notifyCh: make(chan *pgconn.Notification, 4)}
}

func (c *halfOpenConn) Exec(ctx context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	if sql == "SELECT 1" {
		c.pings.Add(1)
		if c.pingBlock {
			<-ctx.Done()
			return pgconn.CommandTag{}, ctx.Err()
		}
		return pgconn.CommandTag{}, c.pingErr
	}
	c.listens.Add(1)
	return pgconn.CommandTag{}, nil
}

func (c *halfOpenConn) WaitForNotification(ctx context.Context) (*pgconn.Notification, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case nt := <-c.notifyCh:
		return nt, nil
	}
}

func (c *halfOpenConn) Close(context.Context) error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	return nil
}

func notifierWith(conn queueNotifyConn) *QueueNotifier {
	n := NewQueueNotifier("postgres://unused", nil)
	n.connect = func(context.Context, string) (queueNotifyConn, error) { return conn, nil }
	n.pingInterval = 10 * time.Millisecond
	n.pingTimeout = 50 * time.Millisecond
	return n
}

func TestDUR312_NotifierDetectsAHalfOpenListen(t *testing.T) {
	t.Parallel()

	t.Run("DUR-312 a ping that fails ends the listen so the notifier reconnects", func(t *testing.T) {
		t.Parallel()
		conn := newHalfOpenConn()
		conn.pingErr = errors.New("write: broken pipe")
		n := notifierWith(conn)

		done := make(chan error, 1)
		go func() {
			connected, err := n.listenLoop(context.Background())
			assert.True(t, connected, "the loop was listening before it noticed")
			done <- err
		}()

		select {
		case err := <-done:
			require.ErrorIs(t, err, conn.pingErr)
		case <-time.After(5 * time.Second):
			t.Fatal("a silent connection that fails its ping was never given up")
		}
		select {
		case <-conn.closed:
		case <-time.After(time.Second):
			t.Fatal("the dead connection was not closed")
		}
	})

	t.Run("DUR-312 a ping that never answers ends the listen within the ping timeout", func(t *testing.T) {
		t.Parallel()
		conn := newHalfOpenConn()
		conn.pingBlock = true
		n := notifierWith(conn)

		done := make(chan error, 1)
		go func() {
			_, err := n.listenLoop(context.Background())
			done <- err
		}()

		select {
		case err := <-done:
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-time.After(5 * time.Second):
			t.Fatal("a ping that never answers parked the notifier")
		}
	})

	t.Run("DUR-312 a healthy connection keeps listening across pings and still wakes", func(t *testing.T) {
		t.Parallel()
		conn := newHalfOpenConn()
		n := notifierWith(conn)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan error, 1)
		go func() {
			_, err := n.listenLoop(ctx)
			done <- err
		}()

		require.Eventually(t, func() bool { return conn.pings.Load() >= 3 }, 5*time.Second, 5*time.Millisecond)
		select {
		case err := <-done:
			t.Fatalf("a healthy connection was given up: %v", err)
		default:
		}

		// Drain the catch-up wake, then prove a real notification still arrives.
		select {
		case <-n.Wake():
		case <-time.After(time.Second):
			t.Fatal("no catch-up wake after LISTEN")
		}
		conn.notifyCh <- &pgconn.Notification{Channel: n.channel}
		select {
		case <-n.Wake():
		case <-time.After(5 * time.Second):
			t.Fatal("a notification after a ping was lost")
		}
		cancel()
		assert.ErrorIs(t, <-done, context.Canceled, "the loop ends with the cancellation that stopped it")
	})

	t.Run("DUR-312 every LISTEN is followed by a wake so a missed notification is read", func(t *testing.T) {
		t.Parallel()
		conn := newHalfOpenConn()
		n := notifierWith(conn)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		go func() { _, _ = n.listenLoop(ctx) }()

		select {
		case <-n.Wake():
		case <-time.After(5 * time.Second):
			t.Fatal("the notifier did not wake its readers after it began listening")
		}
	})
}
