//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// silence is how long a test listens before it says that nothing arrived.
const silence = 300 * time.Millisecond

// link is one connection through a Partition, with the server's end of it.
type link struct{ client, server *net.TCPConn }

// partitioned starts a Partition in front of a listener and returns what opens a
// connection through it. accept waits for the server's end of the next one.
func partitioned(t *testing.T) (p *Partition, dial, accept func() *net.TCPConn) {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	p, err = newPartition(t.Context(), listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(p.Close)

	dial = func() *net.TCPConn {
		t.Helper()
		conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", p.Addr())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		tcp, ok := conn.(*net.TCPConn)
		require.True(t, ok)
		return tcp
	}
	accept = func() *net.TCPConn {
		t.Helper()
		require.NoError(t, listener.SetDeadline(time.Now().Add(5*time.Second)))
		conn, err := listener.AcceptTCP()
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	return p, dial, accept
}

func say(t *testing.T, conn net.Conn, words string) {
	t.Helper()
	_, err := io.WriteString(conn, words)
	require.NoError(t, err)
}

// hears reads exactly words.
func hears(t *testing.T, conn net.Conn, words string) {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	got := make([]byte, len(words))
	_, err := io.ReadFull(conn, got)
	require.NoError(t, err)
	assert.Equal(t, words, string(got))
}

// hearsNothing checks that neither a byte nor a close arrives.
func hearsNothing(t *testing.T, conn net.Conn) {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(silence)))
	n, err := conn.Read(make([]byte, 1))
	assert.Zero(t, n)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
}

// hearsEnd checks that the other side's close arrives.
func hearsEnd(t *testing.T, conn net.Conn) {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err := conn.Read(make([]byte, 1))
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the connection is still open")
}

// TestPartition proves the partition by itself, on plain connections.
func TestPartition(t *testing.T) {
	connect := func(t *testing.T) (*Partition, link) {
		t.Helper()
		p, dial, accept := partitioned(t)
		l := link{client: dial(), server: accept()}
		say(t, l.client, "hello")
		hears(t, l.server, "hello")
		say(t, l.server, "welcome")
		hears(t, l.client, "welcome")
		return p, l
	}

	t.Run("DUR-440 one way stops, the other goes on, and what was sent arrives in order after the heal", func(t *testing.T) {
		for name, tc := range map[string]struct {
			stopped Direction
			ends    func(l link) (silenced, heard *net.TCPConn)
		}{
			"to the server": {ToServer, func(l link) (silenced, heard *net.TCPConn) { return l.client, l.server }},
			"to the client": {ToClient, func(l link) (silenced, heard *net.TCPConn) { return l.server, l.client }},
		} {
			t.Run(name, func(t *testing.T) {
				p, l := connect(t)
				silenced, heard := tc.ends(l)
				p.Stop(tc.stopped)
				say(t, silenced, "one ")
				say(t, silenced, "two")
				hearsNothing(t, heard)
				say(t, heard, "still here")
				hears(t, silenced, "still here")
				assert.Equal(t, 1, p.Open())

				p.Heal(tc.stopped)
				hears(t, heard, "one two")
			})
		}
	})

	t.Run("DUR-440 a close during the partition is learned after it", func(t *testing.T) {
		p, l := connect(t)
		p.Stop(BothWays)
		say(t, l.client, "last words")
		require.NoError(t, l.client.Close())
		hearsNothing(t, l.server)
		assert.Equal(t, 1, p.Open(), "the server still holds the connection")

		p.Heal(BothWays)
		hears(t, l.server, "last words")
		hearsEnd(t, l.server)
		assert.Zero(t, p.Open())
	})

	t.Run("DUR-440 a reset reaches the other side", func(t *testing.T) {
		_, l := connect(t)
		require.NoError(t, l.client.SetLinger(0))
		require.NoError(t, l.client.Close())
		hearsEnd(t, l.server)
	})

	t.Run("DUR-440 a connection opened during the partition is answered after it", func(t *testing.T) {
		for name, stopped := range map[string]Direction{"to the server": ToServer, "to the client": ToClient} {
			t.Run(name, func(t *testing.T) {
				p, dial, accept := partitioned(t)
				p.Stop(stopped)
				client := dial()
				say(t, client, "hello")
				hearsNothing(t, client)
				assert.Zero(t, p.Open())

				p.Heal(stopped)
				server := accept()
				hears(t, server, "hello")
				say(t, server, "welcome")
				hears(t, client, "welcome")
			})
		}
	})

	t.Run("DUR-440 a receiver that reads nothing holds up neither the stop nor the bytes", func(t *testing.T) {
		const size = 32 << 20
		p, l := connect(t)
		var sending conc.WaitGroup
		var sendErr error
		sending.Go(func() { _, sendErr = l.client.Write(bytes.Repeat([]byte("x"), size)) })
		time.Sleep(silence)
		start := time.Now()
		p.Stop(BothWays)
		assert.Less(t, time.Since(start), 2*time.Second)

		p.Heal(BothWays)
		require.NoError(t, l.server.SetReadDeadline(time.Now().Add(30*time.Second)))
		got, err := io.CopyN(io.Discard, l.server, size)
		require.NoError(t, err)
		assert.EqualValues(t, size, got)
		sending.Wait()
		require.NoError(t, sendErr)
	})

	t.Run("DUR-440 a stopped partition closes", func(t *testing.T) {
		p, l := connect(t)
		p.Stop(BothWays)
		say(t, l.client, "never heard")
		p.Close()
		hearsEnd(t, l.client)
		hearsEnd(t, l.server)
	})
}

// TestPartitionOfAGateway stops the network of a gateway, each way and each side, while a
// run is on its way. Nothing closes, and the run finishes after the heal.
func TestPartitionOfAGateway(t *testing.T) {
	// stoppedFor is well under every timeout that would end a stream or a session.
	const stoppedFor = 3 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, GatewayProcesses, 1)
	database, err := g.PartitionPostgres(ctx, g.Process("gateway-1"))
	require.NoError(t, err)
	network, err := g.NewPartition(ctx, g.addrs[0])
	require.NoError(t, err)
	worker := g.worker(ctx, t, "partitioned", []string{network.Addr()}, nil)

	finishes := func(t *testing.T, runID string) []Task {
		t.Helper()
		wctx, wcancel := context.WithTimeout(ctx, recoveryBound)
		defer wcancel()
		status, err := g.WaitRunStatus(wctx, runID, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, status)
		return tasksFor(runID, worker)
	}
	state := func(t *testing.T, runID string) domain.RunStateName {
		t.Helper()
		var got domain.RunStateName
		require.NoError(t, g.DB.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, runID).Scan(&got))
		return got
	}

	t.Run("DUR-440 a task waits for the network to the worker and is run once", func(t *testing.T) {
		network.Stop(ToClient)
		runID, err := g.TriggerRun(ctx, g.jobID, "to-worker")
		require.NoError(t, err)
		require.NoError(t, sleepCtx(ctx, stoppedFor))
		assert.Empty(t, tasksFor(runID, worker), "a task crossed the partition")

		network.Heal(ToClient)
		assert.Len(t, finishes(t, runID), 1)
		assert.Equal(t, 1, worker.Streams())
		assert.Equal(t, 1, network.Open())
	})

	t.Run("DUR-440 an answer waits for the network from the worker and counts", func(t *testing.T) {
		network.Stop(ToServer)
		runID, err := g.TriggerRun(ctx, g.jobID, "from-worker")
		require.NoError(t, err)
		require.NoError(t, sleepCtx(ctx, stoppedFor))
		got := tasksFor(runID, worker)
		require.Len(t, got, 1, "the way to the worker is open")
		assert.True(t, got[0].Answered)
		assert.False(t, isTerminal(state(t, runID)), "the answer crossed the partition")

		network.Heal(ToServer)
		assert.Len(t, finishes(t, runID), 1)
		assert.Equal(t, 1, worker.Streams())
		assert.Equal(t, 1, network.Open())
	})

	for _, tc := range []struct {
		name    string
		stopped Direction
	}{{"the way to the database", ToServer}, {"the way back", ToClient}, {"both ways", BothWays}} {
		t.Run("DUR-440 a gateway that loses "+tc.name+" keeps its streams and its sessions", func(t *testing.T) {
			open := database.Open()
			require.Positive(t, open)
			database.Stop(tc.stopped)
			runID, err := g.TriggerRun(ctx, g.jobID, "database-"+tc.name)
			require.NoError(t, err)
			require.NoError(t, sleepCtx(ctx, stoppedFor))
			assert.Empty(t, tasksFor(runID, worker), "a gateway sent a task it could not have claimed")
			assert.Equal(t, open, database.Open(), "a session was opened or closed across the partition")

			database.Heal(tc.stopped)
			assert.NotEmpty(t, finishes(t, runID))
			assert.Equal(t, 1, worker.Streams(), "the worker lost its stream")
			assert.True(t, g.Process("gateway-1").Running())
		})
	}
}
