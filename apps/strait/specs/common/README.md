# Shared run state machine

`RunFSM.tla` holds the move table of a run once, for every model that moves a run.

```tla
RunMoves == { <<"scheduled", "queued">>, ... }   \* the 22 moves of runMoves
RunStep(s, t)         \* s stays, or <<s, t>> is a move
LiftedStep(A, B)      \* some move leads from a state of A to a state of B
```

A spec that moves a run EXTENDS `RunFSM` through a symlink in its own directory
(`ln -s ../common/RunFSM.tla RunFSM.tla`), defines `RunMovesLegal` over its run-state variable,
and lists it under `PROPERTIES` in its main configuration. A spec whose own words stand for a set
of run states (`done`, `dead`, `final`) maps each word to the states its code path can reach and
uses `LiftedStep`. The narrower the set, the closer the check.

## What keeps it honest

| Check | Where | Fails when |
|---|---|---|
| `TestSpecsRunFSMMatchesDomain` | `internal/domain/specs_runfsm_test.go` | `RunMoves` or `RunStates` differs from `runMoves` and `runStates` in `internal/domain/run_state.go`, in either direction |
| `TestSpecsUseOneRunFSM` | the same file | a spec writes a move between two run states itself, names a run state without extending `RunFSM`, extends it without `RunMovesLegal` or without checking it in its main configuration, or links a module other than `RunFSM` |
| `TestSpecREADMEsNameExistingCode` | `internal/docscheck/specs_test.go` | a Go file or Go name in the second column of a spec's "What each action stands for" table no longer exists under `internal/` or `cmd/` |

A spec that quotes `scheduled`, `queued`, `paused`, `timed_out`, `expired` or `dead_letter` has to
extend `RunFSM`, or be listed with its reason in `specsWithOwnRunStates` when the word is not
`runs.state` (only `drain` is: its `queued` is an executor's view of a ready event). The words
`running`, `waiting`, `completed`, `failed` and `canceled` are not scanned, because webhook
deliveries, requests and cache entries use them too; a spec that moves a run row and uses only
those words has to be added to the check by hand.

## Changing the table

Change `runMoves` in `internal/domain/run_state.go`, `testdata/run_state_moves.md` and
`RunFSM.tla` together. `go test ./internal/domain/` names the move that differs, then `make specs`
shows which models the new move opens.

Not covered: the failure-reason rule of `CheckRunFailureReason` (only `failed` and `dead_letter`
carry a reason), which `Runs.tla` checks as `ReasonOnlyOnFailure` without a derived link; the
workflow run and step state machines, which no model moves.
