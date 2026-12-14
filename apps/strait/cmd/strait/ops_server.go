package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/sourcegraph/conc/pool"

	"strait/internal/api"
	"strait/internal/config"
)

// opsShutdownTimeout bounds how long open requests of the ops listener get.
const opsShutdownTimeout = 5 * time.Second

// opsServer is the listener that answers for a process with no HTTP API: its
// liveness, its readiness and its metrics.
type opsServer struct {
	handler  *api.OpsHandler
	server   *http.Server
	listener net.Listener
	serving  conc.WaitGroup
}

// startOps opens the ops listener of an engine or a gateway. It stops after every
// other service, so a process that is draining still answers its liveness check
// and its metrics.
func startOps(p *process) error {
	ops, err := startOpsServer(p.group, config.OpsAddr(p.cfg), api.NewOpsHandler(api.OpsHandlerDeps{
		Config:         p.cfg,
		HealthRegistry: p.health,
		MetricsHandler: p.metricsHandler,
		RedisClient:    p.redis,
		Version:        version,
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
func startOpsServer(g *pool.ContextPool, addr string, handler *api.OpsHandler) (*opsServer, error) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", addr)
	if err != nil {
		handler.Close()
		return nil, fmt.Errorf("ops listener: %w", err)
	}
	ops := &opsServer{
		handler:  handler,
		listener: listener,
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
	ops.serving.Go(func() {
		if err := ops.server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			failed <- fmt.Errorf("ops server: %w", err)
		}
	})
	g.Go(func(ctx context.Context) error {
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
	o.serving.Wait()
	o.handler.Close()
}
