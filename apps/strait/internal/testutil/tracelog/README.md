# tracelog

Checks the real code against its TLA+ model. A test writes down the steps it saw the code make and the
state after each one, and the model checker says whether the model in `specs/` allows that run. A
model that passes says nothing about code that has moved away from it; this is the check of that.

## Interface

- `Log`: the steps in one order. `Do` runs one step and records it with the state the step returns. `See` records
  a state without a step.
- `State`: the variables of the model the test can read, by their names in the model.
- `Conform(tb, log, Model{Spec, Config, Hidden})`: fails the test when the model does not allow the run, and prints
  the run. `ErrNotAllowed` is the text to look for in a test of a run that must be refused.
- [wftrace](wftrace/README.md) keeps the state of a workflow run in the names of a model, and writes each line to a file
  that a crash test keeps after a kill. [gwtrace](gwtrace/README.md) and [wrtrace](wrtrace/README.md) are such recorders
  for `specs/gatewayroute` and `specs/workerresult`.
- [pipetrace](pipetrace/README.md) logs every move of a pipeline run in its database, and checks each run against
  `specs/pipelinerun`.
- `Refused` fails the test when the model allows the run. `Log.Until` and `Log.WithLast` make the run to refuse from a
  recorded one: a copy cut after a step, and a copy with another state in its last lines.
- `Check` is `Conform` for a test that reads the refusal itself: it returns the error.

## Invariants and gotchas

- Without `everystate` a test is skipped with the reason. In CI (`CI` is set) it fails.
- `Conform` may run in a clean up of the test: it does not use the context of the test, which ends first.
- Start the log with `See`: the first line is the state the model starts from.
- `Do` holds the log while the step runs, so steps of several goroutines take turns. To let them overlap, run them without the
  log and record only the state after all of them, with `Hidden` at the number of steps the model may need to get there.
  The checker then looks for an order of them that gives that state.
- A call that must change nothing, such as a refused send, is a `See` after it.
- Keep `Hidden` as small as the test allows. Each hidden step lets the model explain more, so a wrong run can pass.
- Record as many variables as the test can read. A variable that is left out may have any value.

## Testing

`go test ./internal/testutil/tracelog` needs no checker. Tests that run the checker on real code have the build tag
`integration`, in the package of the code they check. Every test job of CI installs the checker
(`.github/actions/everystate`), so a recording is checked in the shard that runs its test, on each pull request. The
`specs` job also runs the tests whose names begin with TestConform_, beside the models:

```sh
npm install -g everystate@0.4.11
go test -tags integration -run '^TestConform_' ./internal/testutil/tracelog
```
