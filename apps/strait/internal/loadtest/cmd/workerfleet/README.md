# workerfleet

One client process of the gateway load test: it holds a share of the workers, each with a gRPC stream, and
reports to the test. The work is in `loadtest.RunFleetClient`; see [loadtest](../../README.md).

## Interface

```bash
go run -tags=loadtest ./internal/loadtest/cmd/workerfleet -control <host>:<port>
```

`-control` is the address the test prints, and `-name` names the client in its messages. The test sends
everything else. `TestGatewayLoad` starts these processes itself unless it is told to wait for other
machines; [gateway.md](../../../../docs/perf/gateway.md) has the settings.

## Invariants and gotchas

- It builds only with `-tags=loadtest`.
- It ends when the test closes the control connection, and with an error when that connection breaks.
- The control connection has no authentication and carries the API keys of the test. Use a private network.

## Testing

None of its own. The fleet, the control connection and the client are tested in `internal/loadtest`.
