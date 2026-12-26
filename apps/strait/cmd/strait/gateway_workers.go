package main

import (
	"context"
	"log/slog"

	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/wake"
	"strait/internal/workers"
)

// startTaskDelivery makes this process a gateway: its gRPC server sends connected workers the tasks
// that engines address to it. It starts the listener that wakes the server for a task and the sender of
// its own wakes to engines. They outlive the shutdown signal, because open streams do, and end once
// every service has stopped.
func startTaskDelivery(p *process) {
	if !p.cfg.GRPCEnabled {
		return
	}
	id := workers.NewGatewayID(p.cfg.GatewayID)
	tasks := queue.NewQueueNotifier(sessionURL(p.cfg), slog.Default()).ForChannel(workers.GatewayChannel(id))
	engines := wake.NewNodes(slog.Default())
	p.delivery = append(p.delivery, workers.WithGateway(id, tasks.Wake(), engines.Wake))

	loops := newLoopGroup(store.PlatformContext(p.group.outliving(), store.PlatformWorkerStream))
	loops.Go("gateway task wakes", tasks.Run)
	loops.Go("engine wake sender", func(ctx context.Context) { engines.Run(ctx, p.pools.dispatch) })
	p.onStop(loops.stop)
	slog.Info("gateway delivers tasks to its workers", "gateway_id", id)
}
