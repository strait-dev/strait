package main

import (
	"context"
	"log/slog"

	"github.com/sourcegraph/conc"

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

	ctx, cancel := context.WithCancel(store.PlatformContext(context.Background(), store.PlatformWorkerStream))
	var loops conc.WaitGroup
	loops.Go(func() { tasks.Run(ctx) })
	loops.Go(func() { engines.Run(ctx, p.pools.dispatch) })
	p.onStop(func() {
		cancel()
		loops.Wait()
	})
	slog.Info("gateway delivers tasks to its workers", "gateway_id", id)
}
