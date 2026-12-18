# pipetrace

Checks every pipeline run a test makes against [specs/pipelinerun](../../../../specs/pipelinerun/README.md), for rule 3 of
the TLA+ gate of P5. The database records the moves, so a test records without calling anything, and a crash test records
across its kills.

## Interface

- `Watch(t, pool)` installs the log in the database of the pool, and checks, when the test ends, every pipeline run
  created after it.
- `WatchMoves(t, pool)` is `Watch` for a test of the store, which writes the rows of a run in the states it needs. Each
  run is checked from each state the test set up, against the tables of `specs/common` ([RunFSM.tla](../../../../specs/common/RunFSM.tla), [StepRunFSM.tla](../../../../specs/common/StepRunFSM.tla)): every
  later write must be one of their edges, and a final run never moves. A setup is the transaction that created the run,
  the insert of a step run, and a write made with `Fixture`.
- `Fixture(t, pool, sql, args...)` runs a write of the test's setup, which `WatchMoves` and `Watch` do not take as a move of the
  code.
- `Install`, `Mark` and `Check` are `Watch` in parts, for a test that keeps its own database.

## How it records

- Triggers write a row of `tracelog.pipeline_moves` for each insert or change of `runs.state` and `runs.undo_state` of a
  pipeline run, for its delete, and for each insert or change of `pipeline_step_runs.status`. The row commits with the
  write, so a process killed by SIGKILL leaves the moves it committed and none other.
- Each run is checked against `PipelineRun` with the steps of its version in place of the model's three steps `a`, `b`
  and `c`: their refs, their dependencies (`depends_on`), their kind (`job` for a job or a child pipeline, `wait` for an
  approval, an event or a sleep) and their `on_failure` policy. The configuration is `PipelineRun.cfg` with the pauses
  the run took and with wait timeouts on. A move of the model the recording never shows is turned off for that run (a
  hold, a skip of a condition, an operator's move, the reaper's repair of a step that cannot wait), and so is a cost gate
  on a step whose version has no cost limit. That only takes behaviours away from the model, so a run that conforms
  without them conforms with them too, and the checker has fewer hidden steps to try.
- A run the test set up with `Fixture` is checked as `WatchMoves` checks it, against the tables from each setup.
- The first line is the state the run and its steps were inserted in, which the first state of the model must allow:
  each step `pending` or `waiting` by its dependencies, or `completed` when a retry took it over. The other writes of
  the transaction that inserted them follow as lines.
- One line is the state after one transaction (`run`, `undo`, `sr`, `kept`), in the order of its last write. A
  transaction that only starts, holds, skips or ends steps is one line for each write: the model takes each of them as a
  step of its own. A write that changes nothing, such as the start of a wait step stored `waiting`, is no line.
- `Hidden` is the most steps of the model one line needs. A cancel of a step with its run, and a skip in a transaction
  where a step fails or is canceled, are part of the step that ends the run or fails another one. A step that is canceled
  with its own job run is a step of the model, which is on only for a run that shows one.
- A step that runs a job run or a child pipeline and failed from `waiting` never started: the model takes it as one that
  its definition or its data keeps from starting.

## Invariants and gotchas

- The log lives in the schema `tracelog`. `CleanTables` truncates public tables, and a TRUNCATE fires no row trigger.
- The version is read when the check runs. A run whose pipeline version is gone has no dependencies in the model.
- The checks run in the clean up of the test, after its own clean ups registered later.

## Testing

`go test ./internal/testutil/tracelog/pipetrace` checks the lines and the models it writes, that a run which breaks a
promise of `specs/pipelinerun` is refused, and that a move outside the tables is refused after a setup. It needs
`everystate`, as `tracelog` does.
