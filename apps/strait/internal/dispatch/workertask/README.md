# workertask

The result of one task a connected worker ran. `workers` builds it when a waiting dispatch gets
its answer, `dispatch.WorkerTarget` passes it on, and `worker` finalizes the run from it and
closes the assignment.

It is part of `dispatch`'s contract and a shared package of its own, so `workers` can build a
result without importing `dispatch`, which imports the worker plane. It imports only the standard
library.

## Interface

- `Result`: the assignment it closes, the status, the worker's error message and the output.
- `Result.Succeeded` and `Result.FailureMessage`: the one reading of a status.
- `WithSlotTaken` and `SlotTaken`: the worker plane says that a call took the slot of a worker, so the executor stops
  counting the run as waiting for one. Without a listener on the context it does nothing.

## Invariants and gotchas

- Only `StatusSuccess` is a success. An empty or unknown status is a failure.
- The worker plane never hands over a success whose output is not JSON.

## Testing

Unit tests.
