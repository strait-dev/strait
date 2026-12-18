// Package netfault is a TCP proxy that tests put between a client and a real
// server to make the server unreachable and reachable again, or to lose one request or its answer.
package netfault

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"sync"

	"github.com/leonardomso/tick"
)

type mode int

const (
	pass mode = iota
	blackhole
	refuse
)

// Proxy forwards connections to a target. The zero value is not usable; call New.
type Proxy struct {
	listener net.Listener
	target   string

	mu    sync.Mutex
	mode  mode
	conns map[*link]struct{}
	cut   *cut

	loops *tick.Scope
}

type link struct {
	client net.Conn
	server net.Conn
	// lost is set once bytes of this connection were discarded: the stream
	// can no longer be resumed, so Heal closes it.
	lost bool
}

// cut closes every connection once, at the request that contains text or at the answer to it.
type cut struct {
	text     []byte
	onAnswer bool
	done     chan struct{}
	// asked is the connection that carried the request, when the cut waits for its answer.
	asked *link
}

// New starts a proxy on a loopback port that forwards to target.
func New(target string) (*Proxy, error) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("netfault listen: %w", err)
	}
	p := &Proxy{listener: listener, target: target, conns: map[*link]struct{}{}, loops: tick.Open(context.Background(), tick.NoLimit)}
	p.start("netfault-accept", p.accept)
	return p, nil
}

// Addr is the address clients connect to.
func (p *Proxy) Addr() string { return p.listener.Addr().String() }

// Blackhole keeps connections open and drops every byte in both directions, as
// a network that loses packets does. A client sees no reply and no error.
func (p *Proxy) Blackhole() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = blackhole
}

// Refuse closes every connection and each new one, as a stopped server does.
func (p *Proxy) Refuse() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = refuse
	for l := range p.conns {
		p.closeLocked(l)
	}
}

// Heal forwards again. Connections that lost bytes are closed.
func (p *Proxy) Heal() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = pass
	for l := range p.conns {
		if l.lost {
			p.closeLocked(l)
		}
	}
}

// CutRequest closes every connection, once, when a client sends text: the server never reads it. The
// channel closes when that happened. New connections are forwarded.
func (p *Proxy) CutRequest(text string) <-chan struct{} { return p.arm(text, false) }

// CutAnswer closes every connection, once, when the server answers the request that contains text: the
// server did what it was asked, and the client does not know.
func (p *Proxy) CutAnswer(text string) <-chan struct{} { return p.arm(text, true) }

// Close stops the proxy and waits for its goroutines. It raises the panic of one.
func (p *Proxy) Close() {
	_ = p.listener.Close()
	p.Refuse()
	if err := p.loops.Close(context.Background()); err != nil {
		panic(err)
	}
}

func (p *Proxy) arm(text string, onAnswer bool) <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = &cut{text: []byte(text), onAnswer: onAnswer, done: make(chan struct{})}
	return p.cut.done
}

// cutsLocked reports whether the bytes that l carries set off the armed cut, and closes every
// connection when they do.
func (p *Proxy) cutsLocked(l *link, fromClient bool, data []byte) bool {
	c := p.cut
	switch {
	case c == nil:
		return false
	case fromClient && c.asked == nil && bytes.Contains(data, c.text):
		c.asked = l
		if c.onAnswer {
			return false
		}
	case fromClient || c.asked != l:
		return false
	}
	p.cut = nil
	for open := range p.conns {
		p.closeLocked(open)
	}
	close(c.done)
	return true
}

func (p *Proxy) start(name string, f func()) {
	p.loops.Go(name, func(context.Context) (tick.None, error) {
		f()
		return tick.None{}, nil
	})
}

func (p *Proxy) accept() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		server, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", p.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		l := &link{client: client, server: server}
		p.mu.Lock()
		p.conns[l] = struct{}{}
		if p.mode == refuse {
			p.closeLocked(l)
			p.mu.Unlock()
			continue
		}
		p.mu.Unlock()
		p.start("netfault-pipe", func() { p.pipe(l, l.client, l.server) })
		p.start("netfault-pipe", func() { p.pipe(l, l.server, l.client) })
	}
}

func (p *Proxy) pipe(l *link, from, to net.Conn) {
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.closeLocked(l)
	}()
	buf := make([]byte, 32*1024)
	for {
		n, err := from.Read(buf)
		if n > 0 {
			p.mu.Lock()
			if p.cutsLocked(l, from == l.client, buf[:n]) {
				p.mu.Unlock()
				return
			}
			drop := p.mode == blackhole || l.lost
			if drop {
				l.lost = true
			}
			p.mu.Unlock()
			if !drop {
				if _, werr := to.Write(buf[:n]); werr != nil {
					return
				}
			}
		}
		if err != nil {
			return
		}
	}
}

func (p *Proxy) closeLocked(l *link) {
	_ = l.client.Close()
	_ = l.server.Close()
	delete(p.conns, l)
}
