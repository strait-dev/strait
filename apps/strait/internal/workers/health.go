// Package workers registers the standard gRPC health service.
// The actual registration happens in server.go inside buildServer().
// This file documents the health check semantics.
package workers

// Health check notes:
//
// Two services are registered:
//   - "" (empty string): overall server health, always SERVING while the
//     process is up. Used by load balancer and process liveness checks.
//   - "strait.worker.v1.WorkerService": mirrors the overall status.
//
// Server.drain sets both to NOT_SERVING before anything else, so that load balancers
// that watch them stop routing new connections.
