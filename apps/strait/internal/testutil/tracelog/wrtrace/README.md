# wrtrace

Records what a test saw the answer of a worker do to its run, in the names of `specs/workerresult`, for
`everystate conform`. It is a [wftrace](../wftrace/README.md) recorder whose changes name the variables of that
model, so a test writes only what it read from the database.

## Interface

- `New(start...)` starts at the start of the model: a queued run on attempt 1 and claim 1, with no task.
- Changes: `Run(state)`, `Attempt(n)`, `Claim(n)`, `Task(claim, state)`, `TaskAttempt(claim, attempt)`,
  `Waits(claims...)` and `Applied(claim, times)`. The task states are the constants `None`, `Open`, `Recorded`,
  `GivenUp` and `Closed`.
- `Model(up, hidden)` is the model for a test whose package is `up` directories below `apps/strait`.

## Invariants and gotchas

- Claims count from 1 in the order of the test, not as the database numbers them.
- The functions over claims (task, its attempt, applied) start partial, so a line names only the claims the
  test saw.
- The move and the refusal of the model take a mover record that a test cannot name: see their effect with `See`.

## Testing

`TestConform_WorkerResultRecorder` checks recorded runs against the model, with the tags `integration && longtest`,
as [tracelog](../README.md#testing) describes.
