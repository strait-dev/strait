package conformance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/leonardomso/tick"
	"google.golang.org/grpc"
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
}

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
	ctx, cancel := context.WithCancel(worker.Context())
	defer cancel()
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		ctx = metadata.NewOutgoingContext(ctx, metadata.MD{"authorization": md.Get("authorization")})
	}
	gateway, err := workerv1.NewWorkerServiceClient(t.gateway).StreamTasks(ctx)
	if err != nil {
		t.check.ended(number, "server", err)
		return err
	}
	t.loops.Go("conformance tap reader", func(context.Context) (tick.None, error) {
		if err := t.fromWorker(number, worker, gateway); !errors.Is(err, io.EOF) {
			t.check.ended(number, "worker", err)
			cancel()
		}
		return tick.None{}, nil
	})
	return t.fromServer(number, worker, gateway)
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
func (t *tap) fromWorker(number int, worker workerv1.WorkerService_StreamTasksServer, gateway workerv1.WorkerService_StreamTasksClient) error {
	for {
		msg, err := worker.Recv()
		if errors.Is(err, io.EOF) {
			t.check.closed(number)
			return errors.Join(err, gateway.CloseSend())
		}
		if err != nil {
			return err
		}
		t.check.message(number, SideWorker, msg)
		if err := gateway.Send(msg); err != nil {
			return err
		}
	}
}

// fromServer passes the gateway's messages on until the gateway ends the stream, and
// returns the status it ended with.
func (t *tap) fromServer(number int, worker workerv1.WorkerService_StreamTasksServer, gateway workerv1.WorkerService_StreamTasksClient) error {
	for {
		msg, err := gateway.Recv()
		if errors.Is(err, io.EOF) {
			t.check.ended(number, "server", nil)
			return nil
		}
		if err != nil {
			if worker.Context().Err() == nil {
				t.check.ended(number, "server", err)
			}
			return status.Convert(err).Err()
		}
		t.check.message(number, SideServer, msg)
		if err := worker.Send(msg); err != nil {
			return err
		}
	}
}
