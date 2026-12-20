package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"strait/internal/config"
	"strait/internal/rest"
)

// opsShutdownTimeout bounds how long open requests of the ops listener get.
const opsShutdownTimeout = 5 * time.Second

// opsServer is the listener that answers for a process with no HTTP API: its
// liveness, its readiness and its metrics.
type opsServer struct {
	handler  *rest.OpsHandler
	server   *http.Server
	listener net.Listener
	serving  *loopGroup
}

// startOps opens the ops listener of an engine or a gateway. It stops after every
// other service, so a process that is draining still answers its liveness check
// and its metrics.
func startOps(p *process) error {
	ops, err := startOpsServer(p.group, config.OpsAddr(p.cfg), rest.NewOpsHandler(rest.OpsHandlerDeps{
		Config:         p.cfg,
		HealthRegistry: p.health,
		MetricsHandler: p.metricsHandler,
		RedisClient:    p.redis,
		Version:        version,
		TaskHook:       p.taskHook,
	}))
	if err != nil {
		return err
	}
	p.ops = ops
	p.onStop(ops.close)
	return nil
}

// startOpsServer binds addr before it returns, so a port that is taken refuses
// the start. Readiness is refused from the moment g's context ends.
func startOpsServer(g *serviceGroup, addr string, handler *rest.OpsHandler) (*opsServer, error) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", addr)
	if err != nil {
		handler.Close()
		return nil, fmt.Errorf("ops listener: %w", err)
	}
	ops := &opsServer{
		handler:  handler,
		listener: listener,
		serving:  newLoopGroup(g.outliving()),
		server: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      90 * time.Second,
			IdleTimeout:       120 * time.Second,
		},
	}
	slog.Info("ops server listening", "addr", listener.Addr().String())

	failed := make(chan error, 1)
	ops.serving.Go("ops listener", func(context.Context) {
		if err := ops.server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			failed <- fmt.Errorf("ops server: %w", err)
		}
	})
	g.Go("ops readiness", func(ctx context.Context) error {
		select {
		case err := <-failed:
			return err
		case <-ctx.Done():
			handler.Drain()
			return nil
		}
	})
	return ops, nil
}

// close ends the listener. Call it once every other service has stopped.
func (o *opsServer) close() {
	ctx, cancel := context.WithTimeout(context.Background(), opsShutdownTimeout)
	defer cancel()
	if err := o.server.Shutdown(ctx); err != nil {
		slog.Warn("ops server did not stop cleanly", "error", err)
	}
	o.serving.stop()
	o.handler.Close()
}
