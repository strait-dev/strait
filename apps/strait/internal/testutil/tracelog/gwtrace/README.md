# gwtrace

Records what a test saw a run do on the route from an engine to a worker whose stream ends in a gateway, in the
names of `specs/gatewayroute`, for `everystate conform`. It is a [wftrace](../wftrace/README.md) recorder whose
changes name the variables of that model, so a test writes only what it read from the database.

## Interface

- `New(start...)` starts at the start of the model: a queued run on attempt 1 that no engine holds, with no task.
- Changes: `Run(state)`, `Attempt(n)`, `Owned(bool)`, `Waits(task)` (the task the engine waits for, by its place
  from 1, or 0), `Routes(n)` and `Tasks(...Task)`, the rows of the run in the order they were written.
- `Task{Attempt, Gateway, State, Delivered, Cancel}` is one `worker_tasks` row. Its states are the constants
  `Open`, `Result`, `Applied`, `Declined`, `Withdrawn`, `Lost` and `Stopped`.
- `Model(up, hidden)` is the model for a test whose package is `up` directories below `apps/strait`.

## Invariants and gotchas

- The gateways of the model are `g1` and `g2`: start the gateways of a test with those ids.
- The recovery of the model always spends the attempt. A give-back that keeps it, such as a workflow call that
  saved a step, is a requeue of [wrtrace](../wrtrace/README.md) instead.
- The steps of a gateway (the pick, the claim, the send) are not seen by the engine's test: leave them to
  `Hidden`.

## Testing

`TestConform_GatewayRouteRecorder` checks recorded runs against the model, with the tags `integration && longtest`,
as [tracelog](../README.md#testing) describes.
