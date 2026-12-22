package conformance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/leonardomso/tick"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// tap is a gateway address for the worker under test. It passes every message on to the
// real gateway unchanged and shows it to the checker first.
type tap struct {
	workerv1.UnimplementedWorkerServiceServer

	gateway *grpc.ClientConn
	check   *checker

	addr string
	gs   *grpc.Server
	// loops are the server and the readers of the workers' streams. A reader is blocked in
	// its stream until the handler has returned, so it cannot be waited for there.
	loops *tick.Scope

	mu sync.Mutex
	// live is the newest stream.
	live *tapStream
}

// tapStream is one stream of the worker and its counterpart to the gateway.
type tapStream struct {
	number  int
	worker  workerv1.WorkerService_StreamTasksServer
	gateway workerv1.WorkerService_StreamTasksClient
	// release ends the stream to the gateway.
	release context.CancelFunc

	// mu holds a message to the worker and the drop of the stream apart, so a message the checker has seen
	// reaches the worker before the stream ends.
	mu     sync.Mutex
	isDown bool
	// down is closed when drop ends the stream.
	down chan struct{}
}

func (s *tapStream) dropped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isDown
}

// errDropped ends the stream of a worker as a gateway that is gone does.
var errDropped = status.Error(codes.Unavailable, "the conformance tap dropped the stream")

func startTap(ctx context.Context, gatewayAddr string, check *checker) (*tap, error) {
	conn, err := grpc.NewClient(gatewayAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(protocol.MaxServerMessageBytes)))
	if err != nil {
		return nil, fmt.Errorf("dial the gateway: %w", err)
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, errors.Join(fmt.Errorf("listen for the worker: %w", err), conn.Close())
	}
	// The gateway's own limit on a worker message decides, not one of the tap.
	t := &tap{
		gateway: conn, check: check, addr: listener.Addr().String(),
		gs: grpc.NewServer(grpc.MaxRecvMsgSize(2 * protocol.MaxReceivedMessageBytes)),
		// stop ends the loops, also after ctx.
		loops: tick.Open(context.WithoutCancel(ctx), tick.NoLimit),
	}
	workerv1.RegisterWorkerServiceServer(t.gs, t)
	t.loops.Go("conformance tap", func(context.Context) (tick.None, error) {
		_ = t.gs.Serve(listener)
		return tick.None{}, nil
	})
	return t, nil
}

// StreamTasks joins one stream of the worker with one of its own to the gateway.
func (t *tap) StreamTasks(worker workerv1.WorkerService_StreamTasksServer) error {
	number := t.check.opened()
	// A dropped stream stays open to the gateway, so its context does not end with the worker's.
	ctx, cancel := context.WithCancel(context.WithoutCancel(worker.Context()))
	stopFollowing := context.AfterFunc(worker.Context(), cancel)
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		ctx = metadata.NewOutgoingContext(ctx, metadata.MD{"authorization": md.Get("authorization")})
	}
	gateway, err := workerv1.NewWorkerServiceClient(t.gateway).StreamTasks(ctx)
	if err != nil {
		cancel()
		t.check.ended(number, "server", err)
		return err
	}
	s := &tapStream{number: number, worker: worker, gateway: gateway, release: cancel, down: make(chan struct{})}
	t.mu.Lock()
	former := t.live
	t.live = s
	t.mu.Unlock()

	t.loops.Go("conformance tap reader", func(context.Context) (tick.None, error) {
		if err := t.fromWorker(s); !errors.Is(err, io.EOF) && !s.dropped() {
			t.check.ended(number, "worker", err)
			cancel()
		}
		return tick.None{}, nil
	})
	ended := make(chan error, 1)
	t.loops.Go("conformance tap writer", func(context.Context) (tick.None, error) {
		ended <- t.fromServer(s, former)
		return tick.None{}, nil
	})
	select {
	case err := <-ended:
		cancel()
		return err
	case <-s.down:
		stopFollowing()
		return errDropped
	}
}

// drop ends the worker's newest stream as a break in the network does: the worker sees it end, and the gateway
// does not until the worker's next stream is connected.
func (t *tap) drop() {
	t.mu.Lock()
	s := t.live
	t.mu.Unlock()
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.isDown {
		s.isDown = true
		close(s.down)
	}
}

// stop returns the panic of a loop.
func (t *tap) stop(ctx context.Context) error {
	t.gs.Stop()
	_ = t.gateway.Close()
	return t.loops.Close(context.WithoutCancel(ctx))
}

// fromWorker passes the worker's messages on until the stream ends. The error is io.EOF
// after the worker's close, and when the gateway has ended the stream, which fromServer
// reports. Any other is how the worker dropped the stream.
func (t *tap) fromWorker(s *tapStream) error {
	for {
		msg, err := s.worker.Recv()
		if errors.Is(err, io.EOF) {
			t.check.closed(s.number)
			return errors.Join(err, s.gateway.CloseSend())
		}
		if err != nil {
			return err
		}
		t.check.message(s.number, SideWorker, msg)
		if err := s.gateway.Send(msg); err != nil {
			return err
		}
	}
}

// fromServer passes the gateway's messages on until the gateway ends the stream, and
// returns the status it ended with. former is the worker's stream before this one: it ends
// once this one is connected.
func (t *tap) fromServer(s, former *tapStream) error {
	for {
		msg, err := s.gateway.Recv()
		if errors.Is(err, io.EOF) {
			t.endedByServer(s, nil)
			return nil
		}
		if err != nil {
			t.endedByServer(s, err)
			return status.Convert(err).Err()
		}
		if former != nil && msg.GetConnected() != nil {
			former.release()
			former = nil
		}
		if err := t.pass(s, msg); err != nil {
			return err
		}
	}
}

// endedByServer reports the end of a stream the worker still reads.
func (t *tap) endedByServer(s *tapStream, err error) {
	if s.dropped() || (err != nil && s.worker.Context().Err() != nil) {
		return
	}
	t.check.ended(s.number, "server", err)
}

// pass shows a message of the gateway to the checker and sends it to the worker, unless the stream was dropped.
func (t *tap) pass(s *tapStream, msg *workerv1.ServerMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isDown {
		return nil
	}
	t.check.message(s.number, SideServer, msg)
	return s.worker.Send(msg)
}
