# wftrace

Records what a test saw a workflow run do: each move of the run, each journal row and each wait, one line for each
step, in the JSON lines `everystate conform` reads to check it against a model of `specs/`. It is a `tracelog.Log` that keeps the state of
the run in the names of a model, so a test names only what changed.

## Interface

- `New(Vars, start...)` starts a recorder in memory, `Create(path, Vars, start...)` one that also writes each line to a
  new file. `Resume(path, Vars)` reads such a file, perhaps of a process that was killed, and goes on from its last line.
- `Record(action, params, changes...)` records one step of the code; `See(changes...)` a state without a step.
- Changes: `Run(state)`, `Step(key, value)`, `Wait(key, value)`, and `Set` or `SetKey` for any other variable.
- `Vars` names the variables of the run, the journal and the waits. The zero value takes `run`, `journal` and `wait`, the
  names of the workflow models in `specs/`.
- `Log()` is the run for `tracelog.Conform`; `Close()` closes the file.

## Invariants and gotchas

- A line holds the whole state the recorder knows, not only the change. Start with every variable the test can read and
  its first value; a variable that is left out may have any value.
- Keys of the journal and the waits are strings, as the model names them: `"1"` for the first step of `workflowcall`. A
  JSON object matches a function of the model whatever the type of its keys.
- A line is one write to the file. A process killed by SIGKILL after it keeps the line. A line cut by the kill is dropped
  by `Resume`, and the file cut back to the line before it.
- The order of the lines is the order in which the calls took the recorder. Record a step after it committed, and record
  steps of other processes whose order the test does not know with `See` and `tracelog.Model.Hidden`.

## Testing

`go test ./internal/testutil/tracelog/wftrace` needs no checker, and kills a copy of its own process to prove a crash test
keeps its lines. `TestConform_WorkflowRecorder` checks recorded runs against `specs/workflowcall`, in the integration
shards and the `specs` job, as the tests of `tracelog` do:

```sh
npm install -g everystate@0.4.11
go test -tags integration -run '^TestConform_' ./internal/testutil/tracelog/wftrace
```
