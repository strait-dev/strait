//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"sync"
	"time"
)

// Direction is one way, or both, between a client process and the server it dials.
type Direction uint8

const (
	// ToServer is what the client sends to the server.
	ToServer Direction = 1 << iota
	// ToClient is what the server sends to the client.
	ToClient
	// BothWays is the whole link.
	BothWays = ToServer | ToClient
)

// Partition is the network between a client and one server address, as a TCP proxy that
// can stop carrying bytes without closing a socket. A stopped network tells neither side
// anything: a write still succeeds until the socket's buffer is full, and a read waits.
//
// It behaves as a network that loses packets under TCP, which sends them again:
//
//   - What a side sends while its way is stopped arrives after the heal, in order.
//   - A close or a reset while the way is stopped also arrives after the heal. Until then
//     the other side holds a connection whose peer is gone.
//   - A connection opened while either way is stopped is accepted and then answers
//     nothing until the heal, because a listener cannot leave a loopback dial unanswered.
//
// One difference remains: the proxy's sockets answer the keepalives of TCP itself, so only
// a timeout of the protocol above it, such as the pings of gRPC, can notice a partition.
//
// PostgresProxy is the other kind of failure: it closes connections.
type Partition struct {
	listener net.Listener
	target   string
	wg       goroutines
	closed   chan struct{}
	stop     sync.Once

	toServer, toClient *way

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	open  int
}

// NewPartition puts a Partition in front of target, a host:port. Traffic flows until Stop.
// It closes with the stack.
func (s *Stack) NewPartition(ctx context.Context, target string) (*Partition, error) {
	p, err := newPartition(ctx, target)
	if err != nil {
		return nil, err
	}
	s.addCloser(p.Close)
	return p, nil
}

// PartitionPostgres puts a Partition between one process and Postgres and restarts the
// process, so that every connection it has goes through it, those that listen for
// notifications or hold a lock included.
func (s *Stack) PartitionPostgres(ctx context.Context, proc *Process) (*Partition, error) {
	u, err := url.Parse(s.AppDatabaseURL())
	if err != nil {
		return nil, fmt.Errorf("parse stack database url: %w", err)
	}
	p, err := s.NewPartition(ctx, u.Host)
	if err != nil {
		return nil, err
	}
	u.Host = p.Addr()
	proc.SetEnv("DATABASE_URL", u.String())
	if err := proc.Restart(ctx); err != nil {
		return nil, fmt.Errorf("restart %s through the partition: %w", proc.Name(), err)
	}
	return p, nil
}

func newPartition(ctx context.Context, target string) (*Partition, error) {
	var listener net.ListenConfig
	l, err := listener.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for a partition: %w", err)
	}
	p := &Partition{
		listener: l, target: target, closed: make(chan struct{}),
		toServer: newWay(), toClient: newWay(), conns: make(map[net.Conn]struct{}),
	}
	p.wg.Go("accept", p.acceptLoop)
	return p, nil
}

// Addr is the host:port the client dials in place of the server's.
func (p *Partition) Addr() string { return p.listener.Addr().String() }

// Stop stops traffic in the given direction. Once it returns, nothing more crosses.
func (p *Partition) Stop(d Direction) {
	for _, w := range p.ways(d) {
		w.stop()
	}
}

// Heal lets traffic in the given direction flow again, what waited first.
func (p *Partition) Heal(d Direction) {
	for _, w := range p.ways(d) {
		w.heal()
	}
}

// Open counts the connections that reach the server and that neither side has closed, as
// far as the network has told.
func (p *Partition) Open() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.open
}

// Close ends the proxy and every connection. It is safe to call more than once.
func (p *Partition) Close() {
	p.stop.Do(func() {
		close(p.closed)
		_ = p.listener.Close()
		p.mu.Lock()
		for conn := range p.conns {
			_ = conn.Close()
		}
		p.mu.Unlock()
	})
	p.wg.Wait()
}

func (p *Partition) ways(d Direction) []*way {
	var out []*way
	if d&ToServer != 0 {
		out = append(out, p.toServer)
	}
	if d&ToClient != 0 {
		out = append(out, p.toClient)
	}
	return out
}

func (p *Partition) acceptLoop() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			time.Sleep(acceptBackoff)
			continue
		}
		p.wg.Go("connection", func() { p.serve(client) })
	}
}

// serve carries one connection until both sides have closed it.
func (p *Partition) serve(client net.Conn) {
	defer client.Close()
	if !p.track(client) {
		return
	}
	defer p.untrack(client)
	// A connection needs an answer of the server, so it needs both ways.
	if !p.toServer.cross(p.closed, func() {}) || !p.toClient.cross(p.closed, func() {}) {
		return
	}
	dialer := net.Dialer{Timeout: 5 * time.Second}
	server, err := dialer.DialContext(context.Background(), "tcp", p.target)
	if err != nil {
		return
	}
	defer server.Close()
	if !p.track(server) {
		return
	}
	defer p.untrack(server)

	p.addOpen(1)
	var ended sync.Once
	end := func() { ended.Do(func() { p.addOpen(-1) }) }
	defer end()
	var pipes goroutines
	pipes.Go("to server", func() { p.carry(client, server, p.toServer, p.toClient, end) })
	pipes.Go("to client", func() { p.carry(server, client, p.toClient, p.toServer, end) })
	pipes.Wait()
}

// carry copies from one side to the other over w until from closes, and passes the close
// on. When to is gone, from learns it over back, as it would from a reset.
func (p *Partition) carry(from, to net.Conn, w, back *way, end func()) {
	buf := make([]byte, proxyBuffer)
	for {
		n, readErr := from.Read(buf)
		for sent := 0; sent < n; {
			var writeErr error
			if !w.cross(p.closed, func() {
				var wrote int
				wrote, writeErr = writeSome(to, buf[sent:n])
				sent += wrote
			}) {
				return
			}
			if writeErr != nil {
				back.cross(p.closed, func() {
					end()
					_ = from.Close()
				})
				return
			}
		}
		if readErr != nil {
			w.cross(p.closed, func() {
				end()
				closeWrite(to)
			})
			return
		}
	}
}

// writeSlice bounds one write, so that a receiver that reads nothing cannot hold up Stop.
const writeSlice = 50 * time.Millisecond

// writeSome writes what to takes within writeSlice.
func writeSome(to net.Conn, data []byte) (int, error) {
	if err := to.SetWriteDeadline(time.Now().Add(writeSlice)); err != nil {
		return 0, err
	}
	n, err := to.Write(data)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return n, nil
	}
	return n, err
}

// closeWrite ends what conn receives and leaves open what it sends.
func closeWrite(conn io.Closer) {
	if half, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = half.CloseWrite()
		return
	}
	_ = conn.Close()
}

// track takes on a connection, unless the proxy is closed.
func (p *Partition) track(conn net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-p.closed:
		return false
	default:
	}
	p.conns[conn] = struct{}{}
	return true
}

func (p *Partition) untrack(conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, conn)
}

func (p *Partition) addOpen(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.open += n
}

// way is one direction of a Partition.
type way struct {
	// mu is held for reading while something crosses, so that stop waits for it.
	mu sync.RWMutex
	// flows is closed while the way is open.
	flows chan struct{}
}

func newWay() *way {
	flows := make(chan struct{})
	close(flows)
	return &way{flows: flows}
}

func (w *way) stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if isClosed(w.flows) {
		w.flows = make(chan struct{})
	}
}

func (w *way) heal() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !isClosed(w.flows) {
		close(w.flows)
	}
}

// cross runs fn while the way is open, and waits until it is. It reports false when the
// proxy closed first.
func (w *way) cross(closed <-chan struct{}, fn func()) bool {
	for {
		w.mu.RLock()
		flows := w.flows
		if isClosed(flows) {
			fn()
			w.mu.RUnlock()
			return true
		}
		w.mu.RUnlock()
		select {
		case <-flows:
		case <-closed:
			return false
		}
	}
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
