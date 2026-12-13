package wake

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type nodesDB struct {
	mu    sync.Mutex
	sent  [][]string
	err   error
	calls int
	// panics is how many calls panic before the rest are answered.
	panics int
}

func (d *nodesDB) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	if d.calls <= d.panics {
		panic("bug")
	}
	if d.err != nil {
		return pgconn.CommandTag{}, d.err
	}
	channels, _ := args[0].([]string)
	d.sent = append(d.sent, channels)
	return pgconn.CommandTag{}, nil
}

func (d *nodesDB) set(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.err = err
}

func (d *nodesDB) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

func TestNodes(t *testing.T) {
	t.Parallel()

	t.Run("wakes asked for together go in one notification, and the last ones at the end", func(t *testing.T) {
		t.Parallel()
		db := &nodesDB{}
		n := NewNodes(nil)
		for range 5 {
			n.Wake("a")
			n.Wake("b")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		n.Run(ctx, db)
		require.Len(t, db.sent, 1)
		assert.ElementsMatch(t, []string{"a", "b"}, db.sent[0])
	})

	t.Run("a wake that fails is dropped and later ones are sent", func(t *testing.T) {
		t.Parallel()
		db := &nodesDB{err: errors.New("away")}
		n := NewNodes(nil)
		ctx, cancel := context.WithCancel(context.Background())
		var wg conc.WaitGroup
		wg.Go(func() { n.Run(ctx, db) })
		n.Wake("lost")
		require.Eventually(t, func() bool { return db.count() == 1 }, 5*time.Second, time.Millisecond)
		db.set(nil)
		n.Wake("later")
		require.Eventually(t, func() bool { return db.count() == 2 }, 5*time.Second, time.Millisecond)
		cancel()
		wg.Wait()
		assert.Equal(t, [][]string{{"later"}}, db.sent)
	})

	t.Run("a wake that panics is dropped and later ones are sent", func(t *testing.T) {
		t.Parallel()
		db := &nodesDB{panics: 1}
		n := NewNodes(nil)
		ctx, cancel := context.WithCancel(context.Background())
		var wg conc.WaitGroup
		wg.Go(func() { n.Run(ctx, db) })
		n.Wake("lost")
		require.Eventually(t, func() bool { return db.count() == 1 }, 5*time.Second, time.Millisecond)
		n.Wake("later")
		require.Eventually(t, func() bool { return db.count() == 2 }, 5*time.Second, time.Millisecond)
		cancel()
		wg.Wait()
		assert.Equal(t, [][]string{{"later"}}, db.sent)
	})

	t.Run("a channel name fits whatever a node is called", func(t *testing.T) {
		t.Parallel()
		long := NodeChannel("gateway", strings.Repeat("host.example.", 50))
		assert.LessOrEqual(t, len(long), 63, "PostgreSQL cuts a longer name, and two nodes would share it")
		assert.NotEqual(t, long, NodeChannel("gateway", "other"))
		assert.NotEqual(t, NodeChannel("engine", "x"), NodeChannel("gateway", "x"))
	})
}
