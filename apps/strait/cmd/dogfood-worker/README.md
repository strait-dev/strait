# cmd/dogfood-worker

A small worker-mode client for local runs and demonstrations. It connects to the API's gRPC worker plane
with an API key, registers a queue and job slugs, receives runs over the bidirectional stream, waits a
configurable time, and reports success. It is a reference for the protocol in `proto/` and a way to
exercise worker mode without a customer SDK; the crash harness uses its own fake worker.

## Interface

Configured by environment: `DOGFOOD_GRPC_ADDR` (default `localhost:15053`), `DOGFOOD_WORKER_API_KEY`
(required), and the worker id, queue name, job slugs, slots, heartbeat interval and work delay settings
read in `loadConfig`. It stops on SIGINT and SIGTERM.

## Invariants and gotchas

- It speaks `workerv1` from `internal/api/grpc/proto/workerv1`; regenerate that code with `make proto`
  when the `.proto` changes, and keep this client compiling.
- It is not part of the product and carries no tests of the plane; the plane is tested in
  `internal/api/grpc` and `internal/crash`.
