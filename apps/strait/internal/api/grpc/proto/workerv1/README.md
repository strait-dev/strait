# workerv1

The generated Go types and gRPC stubs of the worker protocol. Do not edit the `.pb.go` files.

## Interface

The messages, `WorkerServiceServer` and `WorkerServiceClient`, generated from
[worker.proto](../../../../../proto/worker/v1/worker.proto), which is the source of truth.

## Changing it

Edit the `.proto` file and run `make proto` from `apps/strait`. Customer SDKs speak this protocol from their own
repositories, so a change keeps old workers working: add fields, never renumber or reuse one.

## Testing

None of its own. `internal/api/grpc` tests the messages in use.
