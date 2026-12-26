//go:build crash

package crash

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// PostgresProxy is a TCP proxy between the strait processes and Postgres.
// Failover simulates a primary failover: every open connection drops and
// new connections are refused for the outage, then the same database answers
// again. That matches a failover to a synchronous replica, which keeps every
// committed transaction; transactions open at the cut roll back on the
// server. Behind ProxyPostgres the harness's own pool (Stack.DB) does not go
// through the proxy, so invariant checks keep working during an outage.
//
// Cut and Repoint are the two halves of a failover to another server: the
// proxy is then the address that stays the same, as a hosted database's does
// (PostgresPair).
type PostgresProxy struct {
	listener net.Listener
	wg       goroutines

	mu     sync.Mutex
	target string
	// route counts the targets so far. A connection dialed on an older route is
	// dropped, so a slow dial cannot reach a server the proxy has left.
	route     int
	links     map[*postgresLink]struct{}
	cut       bool
	downUntil time.Time
	closed    bool
	failovers int
	refused   int
}

// postgresLink is one client connection and the server session behind it.
type postgresLink struct {
	client, server net.Conn
	// backend is the process id of the server session, 0 until the server has
	// told it.
	backend atomic.Int32
	// silent drops every byte both ways (Silence).
	silent atomic.Bool
}

func (l *postgresLink) close() {
	_ = l.server.Close()
	_ = l.client.Close()
}

// newPostgresProxy listens on a loopback port and forwards to target, a
// host:port. The caller closes it.
func newPostgresProxy(ctx context.Context, target string) (*PostgresProxy, error) {
	var listener net.ListenConfig
	l, err := listener.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for postgres proxy: %w", err)
	}
	p := &PostgresProxy{listener: l, target: target, links: make(map[*postgresLink]struct{})}
	p.wg.Go("accept", p.acceptLoop)
	return p, nil
}

// ProxyPostgres routes every process of the stack through a new
// PostgresProxy and restarts each process so it reconnects through it. Call
// it before load starts. The proxy closes on test cleanup.
func (s *Stack) ProxyPostgres(ctx context.Context) (*PostgresProxy, error) {
	return s.proxyPostgres(ctx, s.Processes()...)
}

// ProxyPostgresOf is ProxyPostgres for one process, so that the proxy tells which
// server sessions are that process's.
func (s *Stack) ProxyPostgresOf(ctx context.Context, proc *Process) (*PostgresProxy, error) {
	return s.proxyPostgres(ctx, proc)
}

func (s *Stack) proxyPostgres(ctx context.Context, procs ...*Process) (*PostgresProxy, error) {
	u, err := url.Parse(s.AppDatabaseURL())
	if err != nil {
		return nil, fmt.Errorf("parse stack database url: %w", err)
	}
	p, err := newPostgresProxy(ctx, u.Host)
	if err != nil {
		return nil, err
	}
	s.addCloser(p.Close)

	proxied := *u
	proxied.Host = p.Addr()
	for _, proc := range procs {
		proc.SetEnv("DATABASE_URL", proxied.String())
		if err := proc.Restart(ctx); err != nil {
			return nil, fmt.Errorf("restart %s through the postgres proxy: %w", proc.Name(), err)
		}
	}
	return p, nil
}

// Owns reports whether the server session with this process id was opened through
// the proxy and is still open there.
func (p *PostgresProxy) Owns(backend int32) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for l := range p.links {
		if l.backend.Load() == backend {
			return true
		}
	}
	return false
}

// Silence drops every byte of one server session both ways from now on, as a
// network that loses its packets does. The client learns nothing, not even that the
// server ends the session. It reports whether the session is the proxy's.
func (p *PostgresProxy) Silence(backend int32) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for l := range p.links {
		if l.backend.Load() == backend {
			l.silent.Store(true)
			return true
		}
	}
	return false
}

// Addr is the host:port clients connect to. It never changes.
func (p *PostgresProxy) Addr() string { return p.listener.Addr().String() }

// Failover drops every open connection and refuses new ones until outage
// passes. It returns at once; the outage ends on its own.
func (p *PostgresProxy) Failover(outage time.Duration) {
	p.change(func() {
		p.downUntil = time.Now().Add(outage)
		p.failovers++
	})
}

// Cut drops every open connection and refuses new ones until Repoint.
func (p *PostgresProxy) Cut() {
	p.change(func() {
		p.cut = true
		p.failovers++
	})
}

// Repoint sends every new connection to target, a host:port, and ends a Cut.
// Once it returns the old target serves no connection: the open ones are
// dropped, and so is one still being dialed.
func (p *PostgresProxy) Repoint(target string) {
	p.change(func() {
		p.target = target
		p.route++
		p.cut = false
	})
}

// Stats returns how many failovers ran and how many connections the proxy
// refused during outages.
func (p *PostgresProxy) Stats() (failovers, refused int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failovers, p.refused
}

// Close stops the proxy and drops every connection. It is safe to call more
// than once.
func (p *PostgresProxy) Close() {
	p.change(func() { p.closed = true })
	_ = p.listener.Close()
	p.wg.Wait()
}

// change applies fn to the proxy's state and drops every connection opened
// before it.
func (p *PostgresProxy) change(fn func()) {
	p.mu.Lock()
	fn()
	links := slices.Collect(maps.Keys(p.links))
	p.mu.Unlock()
	for _, l := range links {
		l.close()
	}
}

// refusing reports whether the proxy turns connections away. The caller holds
// p.mu.
func (p *PostgresProxy) refusing() bool {
	return p.closed || p.cut || time.Now().Before(p.downUntil)
}

// acceptBackoff is how long the proxy waits after an accept error that is not
// its own close.
const acceptBackoff = 50 * time.Millisecond

func (p *PostgresProxy) acceptLoop() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// A transient accept error, such as running out of file
			// descriptors, would spin this loop without a pause.
			time.Sleep(acceptBackoff)
			continue
		}
		p.mu.Lock()
		refusing := p.refusing()
		if refusing {
			p.refused++
		}
		target, route := p.target, p.route
		p.mu.Unlock()
		if refusing {
			_ = client.Close()
			continue
		}
		p.wg.Go("connection", func() { p.serve(client, target, route) })
	}
}

// serve pipes one client connection to target. Either side closing, or a
// failover closing both, ends both copies.
func (p *PostgresProxy) serve(client net.Conn, target string, route int) {
	dialer := net.Dialer{Timeout: 5 * time.Second}
	server, err := dialer.DialContext(context.Background(), "tcp", target)
	if err != nil {
		_ = client.Close()
		return
	}
	l := &postgresLink{client: client, server: server}
	if !p.track(route, l) {
		l.close()
		return
	}
	defer p.untrack(l)
	var pipes goroutines
	pipes.Go("to server", func() {
		l.forward(server, client, nil)
		l.close()
	})
	pipes.Go("to client", func() {
		l.forward(client, server, l.noteBackend())
		// A silent network does not tell the client that the server is gone.
		if !l.silent.Load() {
			l.close()
		}
	})
	pipes.Wait()
}

// proxyBuffer is how much the proxy reads at a time.
const proxyBuffer = 32 << 10

// forward copies from one side to the other until either ends, shows every chunk to
// see, and drops what it reads once the link is silent.
func (l *postgresLink) forward(to io.Writer, from io.Reader, see func([]byte)) {
	buf := make([]byte, proxyBuffer)
	for {
		n, readErr := from.Read(buf)
		if n > 0 && !l.silent.Load() {
			if see != nil {
				see(buf[:n])
			}
			if _, err := to.Write(buf[:n]); err != nil {
				return
			}
		}
		if readErr != nil {
			return
		}
	}
}

// A server message is a type byte, a length that counts itself, and a body. The
// BackendKeyData message of a startup begins its body with the session's process id.
const (
	messageBackendKey  = 'K'
	messageHeaderBytes = 5
	processIDBytes     = 4
	// maxStartupBytes is past the end of any startup: what is longer is not one, as
	// behind a RedisProxy.
	maxStartupBytes = 8 << 10
)

// noteBackend returns what reads the server's side of a startup for the process id it
// gives the session. The stack's connections use no TLS, so it is in plain text.
func (l *postgresLink) noteBackend() func([]byte) {
	var startup []byte
	done := false
	return func(chunk []byte) {
		if done {
			return
		}
		startup = append(startup, chunk...)
		for len(startup) >= messageHeaderBytes {
			end := 1 + int(binary.BigEndian.Uint32(startup[1:messageHeaderBytes]))
			if startup[0] == messageBackendKey && len(startup) >= messageHeaderBytes+processIDBytes {
				l.backend.Store(int32(binary.BigEndian.Uint32(startup[messageHeaderBytes:]))) //nolint:gosec // a process id fits
				done, startup = true, nil
				return
			}
			if end > len(startup) {
				break
			}
			startup = startup[max(end, messageHeaderBytes):]
		}
		if len(startup) > maxStartupBytes {
			done, startup = true, nil
		}
	}
}

// track takes on a link, unless the proxy has begun to refuse or moved to another
// target since the client was accepted on route.
func (p *PostgresProxy) track(route int, l *postgresLink) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.refusing() || route != p.route {
		return false
	}
	p.links[l] = struct{}{}
	return true
}

func (p *PostgresProxy) untrack(l *postgresLink) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.links, l)
}
