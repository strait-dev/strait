//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

func TestWorkerFleetConnectRamp(t *testing.T) {
	t.Parallel()
	ramp := ConnectRamp{Workers: 10_000, Over: time.Minute}

	t.Run("starts at once and ends before the ramp does", func(t *testing.T) {
		t.Parallel()
		assert.Zero(t, ramp.At(0))
		assert.Equal(t, time.Minute-6*time.Millisecond, ramp.At(9_999))
	})
	t.Run("connects the same number in every second", func(t *testing.T) {
		t.Parallel()
		perSecond := make([]int, 60)
		for i := range ramp.Workers {
			perSecond[ramp.At(i)/time.Second]++
		}
		for second, n := range perSecond {
			assert.InDelta(t, 10_000.0/60, n, 1, "second %d", second)
		}
	})
	t.Run("the shares of several clients add up to one even ramp", func(t *testing.T) {
		t.Parallel()
		const shares = 4
		all := make([]time.Duration, 0, ramp.Workers)
		for share := range shares {
			var own []time.Duration
			for i := share; i < ramp.Workers; i += shares {
				own = append(own, ramp.At(i))
			}
			assert.Len(t, own, ramp.Workers/shares)
			all = append(all, own...)
		}
		slices.Sort(all)
		for i := 1; i < len(all); i++ {
			require.InDelta(t, 6*time.Millisecond, all[i]-all[i-1], float64(time.Microsecond))
		}
	})
	t.Run("a ramp of no length or one worker does not wait", func(t *testing.T) {
		t.Parallel()
		assert.Zero(t, ConnectRamp{Workers: 100}.At(99))
		assert.Zero(t, ConnectRamp{Workers: 1, Over: time.Minute}.At(0))
		assert.Zero(t, ConnectRamp{}.At(5))
	})
	t.Run("a long ramp of many workers does not overflow", func(t *testing.T) {
		t.Parallel()
		long := ConnectRamp{Workers: 10_000_000, Over: 24 * time.Hour}
		assert.InDelta(t, 12*time.Hour, long.At(5_000_000), float64(time.Second))
	})
}

func TestWorkerFleetConfig(t *testing.T) {
	t.Parallel()
	valid := FleetConfig{
		Addr: "127.0.0.1:1", APIKeys: []string{"k"}, Queue: "q", Workers: 3, Shares: 2, Share: 1,
		StreamsPerConn: 1, Heartbeat: time.Second, Slots: 1,
	}
	_, err := NewFleet(valid)
	require.NoError(t, err)
	for name, change := range map[string]func(*FleetConfig){
		"no address":                 func(c *FleetConfig) { c.Addr = "" },
		"no queue":                   func(c *FleetConfig) { c.Queue = "" },
		"no key":                     func(c *FleetConfig) { c.APIKeys = nil },
		"no workers":                 func(c *FleetConfig) { c.Workers = 0 },
		"no slots":                   func(c *FleetConfig) { c.Slots = 0 },
		"a share past the last":      func(c *FleetConfig) { c.Share = 2 },
		"no shares":                  func(c *FleetConfig) { c.Shares = 0 },
		"no streams on a connection": func(c *FleetConfig) { c.StreamsPerConn = 0 },
		"no heartbeat interval":      func(c *FleetConfig) { c.Heartbeat = 0 },
	} {
		cfg := valid
		change(&cfg)
		_, err := NewFleet(cfg)
		assert.Error(t, err, name)
	}
}

func TestWorkerFleetHeartbeatProbe(t *testing.T) {
	t.Parallel()
	start := time.Unix(1_800_000_000, 0)
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	sent := func(worker string, ms int) FleetBeat { return FleetBeat{Worker: worker, At: at(ms).UnixNano()} }

	t.Run("the lag runs to the first read that found the heartbeat", func(t *testing.T) {
		t.Parallel()
		p := NewHeartbeatProbe()
		p.Stored("a", at(0), at(10))
		// The read that finds the heartbeat stored comes before the client's report of it.
		p.Stored("a", at(1_003), at(2_400))
		p.Stored("a", at(1_003), at(2_500))
		p.Sent([]FleetBeat{sent("a", 1_000)})
		lags, missing := p.Lags(at(500), at(10_000))
		assert.Zero(t, missing)
		assert.Equal(t, []HeartbeatLag{{Received: 3 * time.Millisecond, Stored: 1_400 * time.Millisecond}}, lags)
	})
	t.Run("a heartbeat that never arrives counts up to the last read", func(t *testing.T) {
		t.Parallel()
		p := NewHeartbeatProbe()
		p.Stored("a", at(0), at(10))
		p.Stored("a", at(0), at(9_000))
		p.Sent([]FleetBeat{sent("a", 1_000)})
		lags, missing := p.Lags(at(500), at(10_000))
		assert.Equal(t, 1, missing)
		assert.Equal(t, []HeartbeatLag{{Received: 8 * time.Second, Stored: 8 * time.Second}}, lags)
	})
	t.Run("only heartbeats sent inside the window count", func(t *testing.T) {
		t.Parallel()
		p := NewHeartbeatProbe()
		p.Sent([]FleetBeat{sent("a", 100), sent("a", 600), sent("b", 1_000)})
		lags, missing := p.Lags(at(500), at(1_000))
		assert.Len(t, lags, 1)
		assert.Equal(t, 1, missing)
	})
	t.Run("a clock a little behind does not lose the match", func(t *testing.T) {
		t.Parallel()
		p := NewHeartbeatProbe()
		p.Stored("a", at(998), at(1_500))
		p.Sent([]FleetBeat{sent("a", 1_000)})
		lags, missing := p.Lags(at(0), at(10_000))
		assert.Zero(t, missing)
		assert.Equal(t, []HeartbeatLag{{Received: 0, Stored: 500 * time.Millisecond}}, lags)
	})
}

func TestWorkerFleetClockOffset(t *testing.T) {
	t.Parallel()
	start := time.Unix(1_800_000_000, 0)
	const ahead = 3 * time.Second
	observe := func(c *clockOffset, sentAfter, there, back time.Duration) {
		sent := start.Add(sentAfter)
		c.observe(sent, sent.Add(there).Add(ahead), sent.Add(there+back))
	}
	var c clockOffset
	observe(&c, 0, 9*time.Millisecond, time.Millisecond)
	assert.Equal(t, ahead+4*time.Millisecond, c.ahead)
	observe(&c, time.Second, time.Millisecond, time.Millisecond)
	assert.Equal(t, ahead, c.ahead, "the shorter round trip is closer")
	observe(&c, 2*time.Second, 20*time.Millisecond, 0)
	assert.Equal(t, ahead, c.ahead, "a longer one does not replace it")
	observe(&c, 2*time.Minute, 20*time.Millisecond, 0)
	assert.Equal(t, ahead+10*time.Millisecond, c.ahead, "until it is old")
}

//nolint:paralleltest // The limit belongs to the whole process, so no other test may open files meanwhile.
func TestWorkerFleetRaiseFileLimit(t *testing.T) {
	var before syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_NOFILE, &before))
	t.Cleanup(func() { assert.NoError(t, syscall.Setrlimit(syscall.RLIMIT_NOFILE, &before)) })
	low := before
	low.Cur = 256
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_NOFILE, &low))

	require.NoError(t, RaiseFileLimit(1_024))
	var after syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_NOFILE, &after))
	assert.EqualValues(t, 1_024, after.Cur)
	assert.Equal(t, before.Max, after.Max, "a limit under the hard one leaves it alone")

	require.NoError(t, RaiseFileLimit(512))
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_NOFILE, &after))
	assert.EqualValues(t, 1_024, after.Cur, "never lowered")
}

// fakeGateway answers registrations, sends one assignment to each stream and counts the rest.
type fakeGateway struct {
	workerv1.UnimplementedWorkerServiceServer

	refuseFirst atomic.Int64
	// dropFirst streams end right after they connected.
	dropFirst atomic.Int64
	results   atomic.Int64
	beats     atomic.Int64
	open      atomic.Int64
}

func (g *fakeGateway) StreamTasks(stream workerv1.WorkerService_StreamTasksServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	id := first.GetRegistration().GetWorkerId()
	if g.refuseFirst.Add(-1) >= 0 {
		st, err := protocol.Status(&workerv1.ErrorDetail{Code: workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Message: "full"})
		return errors.Join(err, st.Err())
	}
	g.open.Add(1)
	defer g.open.Add(-1)
	if err := stream.Send(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Ack{Ack: &workerv1.Acknowledged{Id: id}}}); err != nil {
		return err
	}
	if err := stream.Send(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Connected{Connected: &workerv1.Connected{}}}); err != nil {
		return err
	}
	if g.dropFirst.Add(-1) >= 0 {
		return status.Error(codes.Unavailable, "gone")
	}
	if err := stream.Send(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_TaskAssignment{
		TaskAssignment: &workerv1.TaskAssignment{RunId: "run-" + id, AssignmentId: "task-" + id, Attempt: 1},
	}}); err != nil {
		return err
	}
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch {
		case msg.GetHeartbeat() != nil:
			g.beats.Add(1)
		case msg.GetTaskResult().GetStatus() == protocol.ResultSuccess:
			g.results.Add(1)
		}
	}
}

func startFakeGateway(t *testing.T) (gateway *fakeGateway, addr string) {
	t.Helper()
	listener := listenLocal(t)
	gateway = &fakeGateway{}
	server := grpc.NewServer()
	workerv1.RegisterWorkerServiceServer(server, gateway)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		assert.NoError(t, <-served)
	})
	return gateway, listener.Addr().String()
}

func listenLocal(t *testing.T) net.Listener {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return listener
}

func TestWorkerFleetClientsConnectHoldAndLeave(t *testing.T) {
	t.Parallel()
	gateway, addr := startFakeGateway(t)
	gateway.refuseFirst.Store(2)
	gateway.dropFirst.Store(3)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	controller := NewFleetController(ctx, listenLocal(t))
	defer controller.Close()
	const clients, workers = 3, 50
	ended := make(chan error, clients)
	for range clients {
		go func() { ended <- RunFleetClient(ctx, controller.Addr(), "test") }()
	}
	require.NoError(t, controller.Start(ctx, clients, FleetConfig{
		Addr: addr, APIKeys: []string{"a", "b"}, Queue: "q", Workers: workers, StreamsPerConn: 4,
		Ramp: 200 * time.Millisecond, Heartbeat: 100 * time.Millisecond, Slots: 1, Work: time.Millisecond, ProbeEvery: 10,
	}))
	require.NoError(t, controller.AwaitOpen(ctx, workers))
	// The last probed worker starts at the end of the ramp, so its first heartbeat can reach the
	// controller after every worker is open: the wait covers it too.
	probed := map[string]bool{}
	require.Eventually(t, func() bool {
		for _, b := range controller.TakeBeats() {
			probed[b.Worker] = true
		}
		total := controller.Total()
		return total.Open == workers && total.Results == workers && gateway.beats.Load() >= 2*workers &&
			len(probed) == workers/10
	}, 20*time.Second, 20*time.Millisecond)

	require.NoError(t, controller.Stop(ctx))
	for range clients {
		controllerClosesAfter(t, controller, ended)
	}
	total := controller.Total()
	assert.Zero(t, total.Open)
	assert.EqualValues(t, workers+3, total.Connects, "a dropped worker connects again")
	assert.Len(t, total.ConnectTook, workers+3)
	assert.Equal(t, map[string]int64{"ERROR_CODE_QUOTA_EXCEEDED": 2}, total.Refused)
	assert.Equal(t, map[string]int64{"Unavailable": 3}, total.Lost)
	assert.EqualValues(t, workers, gateway.results.Load())
	assert.Eventually(t, func() bool { return gateway.open.Load() == 0 }, 5*time.Second, 10*time.Millisecond)

	seen := map[string]bool{}
	for _, a := range total.Assignments {
		seen[a.ID] = true
		assert.WithinDuration(t, time.Now(), time.Unix(0, a.At), time.Minute)
	}
	assert.Len(t, seen, workers, "every worker got its own assignment")
	for _, b := range controller.TakeBeats() {
		probed[b.Worker] = true
	}
	assert.Len(t, probed, workers/10, "only the probed workers report their heartbeats")
	assert.Empty(t, controller.TakeBeats())
}

// controllerClosesAfter ends the conversation, which is what lets a client that is done return.
func controllerClosesAfter(t *testing.T, controller *FleetController, ended <-chan error) {
	t.Helper()
	controller.Close()
	assert.NoError(t, <-ended)
}

func TestWorkerFleetReportsALostClient(t *testing.T) {
	t.Parallel()
	_, addr := startFakeGateway(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	controller := NewFleetController(ctx, listenLocal(t))
	defer controller.Close()

	clientCtx, kill := context.WithCancel(ctx)
	ended := make(chan error, 1)
	go func() { ended <- RunFleetClient(clientCtx, controller.Addr(), "doomed") }()
	require.NoError(t, controller.Start(ctx, 1, FleetConfig{
		Addr: addr, APIKeys: []string{"a"}, Queue: "q", Workers: 2, StreamsPerConn: 1, Heartbeat: time.Second, Slots: 1,
	}))
	require.NoError(t, controller.AwaitOpen(ctx, 2))
	kill()
	require.Error(t, <-ended)
	require.Eventually(t, func() bool { return controller.Err() != nil }, 5*time.Second, 10*time.Millisecond)
	require.ErrorContains(t, controller.Err(), "doomed")
	assert.Zero(t, controller.Open())
}

// TestWorkerFleetCountsHeldTasks is the credit check of WRK-162 in the report: the most tasks one worker
// held, and the assignments that reached a worker whose slots were all taken, are kept across takes and
// merged over clients by maximum and by sum.
func TestWorkerFleetCountsHeldTasks(t *testing.T) {
	t.Parallel()
	r := newFleetRecorder()
	r.holding(1, 2)
	r.holding(2, 2)
	first := r.take()
	r.holding(3, 2)
	second := r.take()

	assert.Equal(t, int32(2), first.MostHeld)
	assert.Zero(t, first.OverSlots)
	assert.Equal(t, int32(3), second.MostHeld)
	assert.Equal(t, int64(1), second.OverSlots)

	var total FleetReport
	total.add(&first, 0)
	total.add(&second, 0)
	assert.Equal(t, int32(3), total.MostHeld)
	assert.Equal(t, int64(1), total.OverSlots)
}
