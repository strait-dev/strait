# workerv1

The generated Go types and gRPC stubs of the worker protocol. Do not edit the `.pb.go` files.

## Interface

The messages, `WorkerServiceServer` and `WorkerServiceClient`, generated from
[worker.proto](../../../../proto/worker/v1/worker.proto), which is the source of truth.

## Changing it

Edit the `.proto` file and run `make proto` from `apps/strait`. Customer SDKs speak this protocol from their own
repositories, so a change keeps old workers working: add fields, never renumber or reuse one. `buf breaking` compares the file
with the released protocol and fails in CI on a change that breaks it; the [protocol](../../protocol/README.md)
package says how to release a version.

## Testing

None of its own. `internal/workers` tests the messages in use.
