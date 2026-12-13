//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"sync"
	"time"

	"github.com/sourcegraph/conc"
)

// PostgresProxy is a TCP proxy between the strait processes and Postgres.
// Failover simulates a primary failover: every open connection drops and
// new connections are refused for the outage, then the same database answers
// again. That matches a failover to a synchronous replica, which keeps every
// committed transaction; transactions open at the cut roll back on the
// server. The harness's own pool (Stack.DB) does not go through the proxy, so
// invariant checks keep working during an outage.
type PostgresProxy struct {
	listener net.Listener
	target   string
	wg       conc.WaitGroup

	mu        sync.Mutex
	conns     map[net.Conn]struct{}
	downUntil time.Time
	closed    bool
	failovers int
	refused   int
}

// ProxyPostgres routes every process of the stack through a new
// PostgresProxy and restarts each process so it reconnects through it. Call
// it before load starts. The proxy closes on test cleanup.
func (s *Stack) ProxyPostgres(ctx context.Context) (*PostgresProxy, error) {
	u, err := url.Parse(s.appURL)
	if err != nil {
		return nil, fmt.Errorf("parse stack database url: %w", err)
	}
	var listener net.ListenConfig
	l, err := listener.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for postgres proxy: %w", err)
	}
	p := &PostgresProxy{listener: l, target: u.Host, conns: make(map[net.Conn]struct{})}
	p.wg.Go(p.acceptLoop)
	s.addCloser(p.Close)

	proxied := *u
	proxied.Host = l.Addr().String()
	for _, proc := range s.procs {
		proc.SetEnv("DATABASE_URL", proxied.String())
		if err := proc.Restart(ctx); err != nil {
			return nil, fmt.Errorf("restart %s through the postgres proxy: %w", proc.Name(), err)
		}
	}
	return p, nil
}

// Failover drops every open connection and refuses new ones until outage
// passes. It returns at once; the outage ends on its own.
func (p *PostgresProxy) Failover(outage time.Duration) {
	p.mu.Lock()
	p.downUntil = time.Now().Add(outage)
	p.failovers++
	conns := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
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
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	conns := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	_ = p.listener.Close()
	for _, c := range conns {
		_ = c.Close()
	}
	p.wg.Wait()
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
		down := time.Now().Before(p.downUntil)
		if down {
			p.refused++
		}
		closed := p.closed
		p.mu.Unlock()
		if down || closed {
			_ = client.Close()
			continue
		}
		p.wg.Go(func() { p.serve(client) })
	}
}

// serve pipes one client connection to Postgres. Either side closing, or a
// failover closing both, ends both copies.
func (p *PostgresProxy) serve(client net.Conn) {
	dialer := net.Dialer{Timeout: 5 * time.Second}
	server, err := dialer.DialContext(context.Background(), "tcp", p.target)
	if err != nil {
		_ = client.Close()
		return
	}
	if !p.track(client, server) {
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

func (p *PostgresProxy) track(conns ...net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || time.Now().Before(p.downUntil) {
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
