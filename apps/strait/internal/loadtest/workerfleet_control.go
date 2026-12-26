//go:build loadtest

package loadtest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
)

// A fleet is several client processes, on this machine or on others, that one test drives. Each
// process connects to the test's control port and the two exchange JSON lines: the test sends the
// config, pings and the stop, the client sends its reports.

const (
	// fleetReportEvery is how often a client reports.
	fleetReportEvery = 250 * time.Millisecond
	fleetPingEvery   = time.Second
	// fleetClockMaxAge is how long a comparison of two clocks is used before a newer one with a
	// slower round trip replaces it, because clocks drift.
	fleetClockMaxAge = time.Minute
	// fleetFirstPings is how many answers a client gives before its clock counts as known.
	fleetFirstPings  = 5
	fleetDialTimeout = 10 * time.Second
	// fleetSpareFiles is what a process needs open beside its worker connections.
	fleetSpareFiles = 256
)

// fleetCommand is a line from the test.
type fleetCommand struct {
	Config *FleetConfig `json:"config,omitempty"`
	// Ping is the unix nanosecond the test sent the line.
	Ping int64 `json:"ping,omitempty"`
	Stop bool  `json:"stop,omitempty"`
}

// fleetAnswer is a line from a client.
type fleetAnswer struct {
	Name string `json:"name,omitempty"`
	// Pong is the ping it answers, and Clock the client's own time.
	Pong   int64        `json:"pong,omitempty"`
	Clock  int64        `json:"clock,omitempty"`
	Report *FleetReport `json:"report,omitempty"`
	Done   bool         `json:"done,omitempty"`
	Error  string       `json:"error,omitempty"`
}

// lineWriter writes JSON lines from several goroutines.
type lineWriter struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func (w *lineWriter) write(line any) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.enc.Encode(line); err != nil {
		return fmt.Errorf("write a control line: %w", err)
	}
	return nil
}

// fleetClient is the state of one client process.
type fleetClient struct {
	out   *lineWriter
	fleet *Fleet
	// done is set once the workers have left and the test was told.
	done atomic.Bool
}

// RunFleetClient is one client process: it connects to the control address, runs the workers it is
// told to, and returns once they have left.
func RunFleetClient(ctx context.Context, control, name string) error {
	dialer := net.Dialer{Timeout: fleetDialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", control)
	if err != nil {
		return fmt.Errorf("connect to the fleet control at %s: %w", control, err)
	}
	return runLoad(ctx, func(ctx context.Context, g *tick.Group) error {
		return serveFleetClient(ctx, g, conn, name)
	})
}

// serveFleetClient follows the commands of the test until the conversation ends.
func serveFleetClient(ctx context.Context, g *tick.Group, conn net.Conn, name string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Closing the connection is what ends the read of the next command.
	g.Go("close the connection", task(func() {
		<-ctx.Done()
		_ = conn.Close()
	}))

	c := &fleetClient{out: &lineWriter{enc: json.NewEncoder(conn)}}
	if err := c.out.write(fleetAnswer{Name: name}); err != nil {
		return err
	}
	lines := json.NewDecoder(bufio.NewReader(conn))
	for {
		var cmd fleetCommand
		if err := lines.Decode(&cmd); err != nil {
			if c.done.Load() && (errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed)) {
				return nil
			}
			return fmt.Errorf("the fleet control went away: %w", err)
		}
		if err := c.follow(ctx, cmd, g); err != nil {
			return err
		}
	}
}

// follow carries out one command.
func (c *fleetClient) follow(ctx context.Context, cmd fleetCommand, g *tick.Group) error {
	if cmd.Ping != 0 {
		return c.out.write(fleetAnswer{Pong: cmd.Ping, Clock: time.Now().UnixNano()})
	}
	if cmd.Config != nil && c.fleet == nil {
		// A connection needs one file. The rest is room for the process itself.
		if err := RaiseFileLimit(uint64(cmd.Config.Workers/cmd.Config.Shares) + fleetSpareFiles); err != nil {
			return errors.Join(err, c.out.write(fleetAnswer{Error: err.Error()}))
		}
		fleet, err := NewFleet(*cmd.Config)
		if err != nil {
			return errors.Join(err, c.out.write(fleetAnswer{Error: err.Error()}))
		}
		c.fleet = fleet
		g.Go("hold the fleet", task(func() { c.hold(ctx, g) }))
	}
	if cmd.Stop && c.fleet != nil {
		c.fleet.Stop()
	}
	return nil
}

// hold runs the workers and reports until they have left.
func (c *fleetClient) hold(ctx context.Context, g *tick.Group) {
	ended := make(chan error, 1)
	// Run returns a panic of a worker as an error, so the last report always comes.
	g.Go("fleet", task(func() { ended <- c.fleet.Run(ctx) }))

	ticker := time.NewTicker(fleetReportEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			report := c.fleet.Report()
			if c.out.write(fleetAnswer{Report: &report}) != nil {
				// The test is gone. The read loop ends for the same reason and cancels ctx.
				return
			}
		case err := <-ended:
			if ctx.Err() != nil {
				// The client was killed. Its workers left because of that, not because the test
				// stopped them, so it must not look like a client that is done.
				return
			}
			report := c.fleet.Report()
			last := fleetAnswer{Report: &report, Done: true}
			if err != nil {
				last.Error = err.Error()
			}
			c.done.Store(true)
			_ = c.out.write(last)
			return
		}
	}
}

// FleetController drives the client processes of one fleet and adds up their reports.
type FleetController struct {
	listener net.Listener
	accept   *tick.Scope
	cancel   context.CancelFunc

	mu sync.Mutex
	// clients are in the order they connected, which is their share of the fleet.
	clients []*fleetMember
	total   FleetReport
	errs    []error
	started bool
}

// fleetMember is one client process as the test sees it. FleetController.mu guards its fields.
type fleetMember struct {
	name  string
	out   *lineWriter
	open  int
	done  bool
	clock clockOffset
}

// clockOffset is how far another machine's clock is ahead of this one's.
type clockOffset struct {
	ahead     time.Duration
	roundTrip time.Duration
	at        time.Time
	answers   int
}

// observe takes in one ping. The answer with the shortest round trip says the most, because the
// other clock was read somewhere within it.
func (c *clockOffset) observe(sent, answered, now time.Time) {
	c.answers++
	roundTrip := now.Sub(sent)
	if c.answers > 1 && roundTrip > c.roundTrip && now.Sub(c.at) < fleetClockMaxAge {
		return
	}
	c.roundTrip, c.at = roundTrip, now
	c.ahead = answered.Sub(sent.Add(roundTrip / 2))
}

// NewFleetController accepts client processes on listener until Close.
func NewFleetController(ctx context.Context, listener net.Listener) *FleetController {
	ctx, cancel := context.WithCancel(ctx)
	c := &FleetController{listener: listener, cancel: cancel, accept: tick.Open(context.WithoutCancel(ctx), 1)}
	c.accept.Go("accept clients", func(context.Context) (tick.None, error) {
		c.fail(runLoad(ctx, func(_ context.Context, g *tick.Group) error { return c.acceptClients(ctx, g) }))
		return tick.None{}, nil
	})
	return c
}

// Addr is the address the clients connect to.
func (c *FleetController) Addr() string { return c.listener.Addr().String() }

// Close ends the connections to the clients, which makes them end too.
func (c *FleetController) Close() {
	c.cancel()
	_ = c.listener.Close()
	c.fail(c.accept.Close(context.Background()))
}

// ping compares the clocks, quickly at first so that the fleet can start.
func (m *fleetMember) ping(ctx context.Context) {
	for i := 0; ; i++ {
		if m.out.write(fleetCommand{Ping: time.Now().UnixNano()}) != nil {
			return
		}
		pause := fleetPingEvery
		if i < fleetFirstPings {
			pause /= 20
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// Start waits for clients processes, splits cfg over them and starts the ramp.
func (c *FleetController) Start(ctx context.Context, clients int, cfg FleetConfig) error {
	if err := c.await(ctx, func() bool {
		ready := 0
		for _, m := range c.clients {
			if m.clock.answers >= fleetFirstPings {
				ready++
			}
		}
		return ready >= clients
	}); err != nil {
		return fmt.Errorf("wait for %d fleet clients: %w", clients, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.started = true
	for i, m := range c.clients {
		share := cfg
		share.Share, share.Shares = i, len(c.clients)
		if err := share.validate(); err != nil {
			return err
		}
		if err := m.out.write(fleetCommand{Config: &share}); err != nil {
			return fmt.Errorf("start fleet client %s: %w", m.name, err)
		}
	}
	return nil
}

// Stop makes every worker leave and waits until they have.
func (c *FleetController) Stop(ctx context.Context) error {
	c.mu.Lock()
	for _, m := range c.clients {
		// A client that is gone is in errs already.
		_ = m.out.write(fleetCommand{Stop: true})
	}
	c.mu.Unlock()
	if err := c.poll(ctx, func() bool {
		for _, m := range c.clients {
			if !m.done {
				return false
			}
		}
		return true
	}); err != nil {
		return fmt.Errorf("wait for the fleet to leave: %w", err)
	}
	return c.Err()
}

// AwaitOpen waits until workers are connected.
func (c *FleetController) AwaitOpen(ctx context.Context, workers int) error {
	return c.await(ctx, func() bool { return c.openLocked() >= workers })
}

const fleetPollEvery = 50 * time.Millisecond

// Err is what went wrong in the clients so far.
func (c *FleetController) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return errors.Join(c.errs...)
}

// Total is everything the fleet reported, with the times on this machine's clock. Heartbeats of
// probed workers are left out: TakeBeats hands them over.
func (c *FleetController) Total() FleetReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	total := c.total
	total.Open = c.openLocked()
	total.Refused = addCounts(nil, c.total.Refused)
	total.Lost = addCounts(nil, c.total.Lost)
	total.ConnectTook = append([]time.Duration(nil), c.total.ConnectTook...)
	total.Assignments = append([]FleetAssignment(nil), c.total.Assignments...)
	total.Beats = nil
	return total
}

// Open is how many workers are connected.
func (c *FleetController) Open() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.openLocked()
}

// TakeBeats returns the heartbeats the probed workers sent since the call before.
func (c *FleetController) TakeBeats() []FleetBeat {
	c.mu.Lock()
	defer c.mu.Unlock()
	beats := c.total.Beats
	c.total.Beats = nil
	return beats
}

// acceptClients serves each client until Close. A conversation that panics is an error of
// the fleet and ends no other one.
func (c *FleetController) acceptClients(ctx context.Context, g *tick.Group) error {
	for {
		conn, err := c.listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("accept a fleet client: %w", err)
		}
		g.Go("client", task(func() {
			c.fail(runLoad(ctx, func(ctx context.Context, g *tick.Group) error {
				c.serve(ctx, g, conn)
				return nil
			}))
		}))
	}
}

// fail records what broke on this side, so that the test sees it at its next wait.
func (c *FleetController) fail(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.errs = append(c.errs, fmt.Errorf("fleet controller: %w", err))
}

// serve is the conversation with one client.
func (c *FleetController) serve(ctx context.Context, g *tick.Group, conn net.Conn) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	lines := json.NewDecoder(bufio.NewReader(conn))
	g.Go("close the connection", task(func() {
		<-ctx.Done()
		_ = conn.Close()
	}))
	var hello fleetAnswer
	if err := lines.Decode(&hello); err != nil {
		return
	}
	member := &fleetMember{name: hello.Name, out: &lineWriter{enc: json.NewEncoder(conn)}}
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return
	}
	c.clients = append(c.clients, member)
	c.mu.Unlock()
	g.Go("ping", task(func() { member.ping(ctx) }))

	for {
		var answer fleetAnswer
		if err := lines.Decode(&answer); err != nil {
			c.gone(ctx, member, err)
			return
		}
		c.take(member, &answer, time.Now())
	}
}

func (c *FleetController) take(m *fleetMember, answer *fleetAnswer, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if answer.Pong != 0 {
		m.clock.observe(time.Unix(0, answer.Pong), time.Unix(0, answer.Clock), now)
	}
	if answer.Report != nil {
		m.open = answer.Report.Open
		c.total.add(answer.Report, m.clock.ahead)
	}
	if answer.Error != "" {
		c.errs = append(c.errs, fmt.Errorf("fleet client %s: %s", m.name, answer.Error))
	}
	m.done = m.done || answer.Done
}

// gone records a client that left before its workers did.
func (c *FleetController) gone(ctx context.Context, m *fleetMember, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m.open = 0
	if !m.done && ctx.Err() == nil {
		m.done = true
		c.errs = append(c.errs, fmt.Errorf("fleet client %s went away: %w", m.name, err))
	}
}

// await polls ready, which runs under mu, until it is true, a client failed or ctx ends.
func (c *FleetController) await(ctx context.Context, ready func() bool) error {
	if err := c.poll(ctx, func() bool { return len(c.errs) > 0 || ready() }); err != nil {
		return err
	}
	return c.Err()
}

func (c *FleetController) poll(ctx context.Context, ready func() bool) error {
	ticker := time.NewTicker(fleetPollEvery)
	defer ticker.Stop()
	for {
		c.mu.Lock()
		ok := ready()
		c.mu.Unlock()
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (c *FleetController) openLocked() int {
	open := 0
	for _, m := range c.clients {
		open += m.open
	}
	return open
}
