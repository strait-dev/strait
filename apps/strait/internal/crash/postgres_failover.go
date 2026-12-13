//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/sourcegraph/conc"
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
	wg       conc.WaitGroup

	mu     sync.Mutex
	target string
	// route counts the targets so far. A connection dialed on an older route is
	// dropped, so a slow dial cannot reach a server the proxy has left.
	route     int
	conns     map[net.Conn]struct{}
	cut       bool
	downUntil time.Time
	closed    bool
	failovers int
	refused   int
}

// newPostgresProxy listens on a loopback port and forwards to target, a
// host:port. The caller closes it.
func newPostgresProxy(ctx context.Context, target string) (*PostgresProxy, error) {
	var listener net.ListenConfig
	l, err := listener.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for postgres proxy: %w", err)
	}
	p := &PostgresProxy{listener: l, target: target, conns: make(map[net.Conn]struct{})}
	p.wg.Go(p.acceptLoop)
	return p, nil
}

// ProxyPostgres routes every process of the stack through a new
// PostgresProxy and restarts each process so it reconnects through it. Call
// it before load starts. The proxy closes on test cleanup.
func (s *Stack) ProxyPostgres(ctx context.Context) (*PostgresProxy, error) {
	u, err := url.Parse(s.appURL)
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
	for _, proc := range s.procs {
		proc.SetEnv("DATABASE_URL", proxied.String())
		if err := proc.Restart(ctx); err != nil {
			return nil, fmt.Errorf("restart %s through the postgres proxy: %w", proc.Name(), err)
		}
	}
	return p, nil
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
	conns := slices.Collect(maps.Keys(p.conns))
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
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
		p.wg.Go(func() { p.serve(client, target, route) })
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
	if !p.track(route, client, server) {
		_ = client.Close()
		_ = server.Close()
		return
	}
	defer p.untrack(client, server)
	var pipes conc.WaitGroup
	pipes.Go(func() {
		_, _ = io.Copy(server, client)
		_ = server.Close()
		_ = client.Close()
	})
	pipes.Go(func() {
		_, _ = io.Copy(client, server)
		_ = server.Close()
		_ = client.Close()
	})
	pipes.Wait()
}

// track takes on the connections of one client, unless the proxy has begun to
// refuse or moved to another target since the client was accepted on route.
func (p *PostgresProxy) track(route int, conns ...net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.refusing() || route != p.route {
		return false
	}
	for _, c := range conns {
		p.conns[c] = struct{}{}
	}
	return true
}

func (p *PostgresProxy) untrack(conns ...net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range conns {
		delete(p.conns, c)
	}
}
