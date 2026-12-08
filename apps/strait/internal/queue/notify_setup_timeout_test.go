package queue

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hangingConn accepts the connection and then never answers a statement.
type hangingConn struct{ closed chan struct{} }

func (c *hangingConn) Exec(ctx context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	<-ctx.Done()
	return pgconn.CommandTag{}, ctx.Err()
}

func (c *hangingConn) WaitForNotification(ctx context.Context) (*pgconn.Notification, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *hangingConn) Close(context.Context) error {
	close(c.closed)
	return nil
}

// DUR-305: a database that accepts the notifier's connection and then goes
// quiet must not park the notifier before its first wake.
func TestDUR305_NotifierSetupHasADeadline(t *testing.T) {
	t.Parallel()

	t.Run("DUR-305 a LISTEN that never answers ends the attempt and closes the connection", func(t *testing.T) {
		t.Parallel()
		conn := &hangingConn{closed: make(chan struct{})}
		n := NewQueueNotifier("postgres://unused", nil)
		n.setupTimeout = 50 * time.Millisecond
		n.connect = func(context.Context, string) (queueNotifyConn, error) { return conn, nil }

		type result struct {
			connected bool
			err       error
		}
		done := make(chan result, 1)
		go func() {
			connected, err := n.listenLoop(context.Background())
			done <- result{connected, err}
		}()

		select {
		case got := <-done:
			assert.False(t, got.connected)
			require.ErrorIs(t, got.err, context.DeadlineExceeded)
		case <-time.After(5 * time.Second):
			t.Fatal("the notifier is still waiting for LISTEN to answer")
		}
		select {
		case <-conn.closed:
		case <-time.After(time.Second):
			t.Fatal("the connection that failed to LISTEN was not closed")
		}
	})
}
