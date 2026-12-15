# Shared state machines

`RunFSM.tla` holds the move tables of a run once, for every model that moves a run.

```tla
RunMoves == { <<"scheduled", "queued">>, ... }   \* the 22 moves of runMoves
RunStep(s, t)         \* s stays, or <<s, t>> is a move
LiftedStep(A, B)      \* some move leads from a state of A to a state of B
CodeFirstStep(s, t)   \* RunStep, or a move of CodeFirstOnlyMoves
PipelineStep(s, t)    \* s stays, or <<s, t>> is one of the 10 PipelineMoves
UndoStep(s, t)        \* the same for runs.undo_state, with "none" for NULL
```

`RunMoves` is the table of a job. A workflow or agent run is checked with `CodeFirstStep` and a
pipeline run with `PipelineStep`. A model of a workflow run that takes job moves only may keep
`RunStep`, which allows less.

A spec that moves a run EXTENDS `RunFSM` through a symlink in its own directory
(`ln -s ../common/RunFSM.tla RunFSM.tla`), defines `RunMovesLegal` over its run-state variable,
and lists it under `PROPERTIES` in its main configuration. A spec whose own words stand for a set
of run states (`done`, `dead`, `final`) maps each word to the states its code path can reach and
uses `LiftedStep`. The narrower the set, the closer the check.

## What keeps it honest

| Check | Where | Fails when |
|---|---|---|
| `TestSpecsRunFSMMatchesDomain` | `internal/domain/specs_runfsm_test.go` | `RunMoves` or `RunStates` differs from `runMoves` and `runStates` in `internal/domain/run_state.go`, in either direction |
| `TestSpecsRunFSMMatchesDomain`, `RUNFSM-004` and `RUNFSM-005` | the same file | the tables of code-first and pipeline runs, `PipelineStates`, `UndoMoves` or `UndoneStates` differ from `run_kind_state.go` or `undo_state.go` |
| `TestSpecsUseOneRunFSM` | the same file | a spec writes a move between two run states itself, names a run state without extending `RunFSM`, extends it without `RunMovesLegal` or without checking it in its main configuration, or links a module that is not a shared module of `common/` |
| `TestSpecREADMEsNameExistingCode` | `internal/docscheck/specs_test.go` | a Go file or Go name in the second column of a spec's "What each action stands for" table no longer exists under `internal/` or `cmd/` |

A spec that quotes `scheduled`, `queued`, `paused`, `timed_out`, `expired` or `dead_letter` has to
extend `RunFSM`, or be listed with its reason in `specsWithOwnRunStates` when the word is not
`runs.state` (only `drain` is: its `queued` is an executor's view of a ready event). The words
`running`, `waiting`, `completed`, `failed` and `canceled` are not scanned, because webhook
deliveries, requests and cache entries use them too; a spec that moves a run row and uses only
those words has to be added to the check by hand.

## Changing the table

Change `runMoves` in `internal/domain/run_state.go`, `testdata/run_state_moves.md` and
`RunFSM.tla` together. The moves of the other kinds are in `internal/domain/run_kind_state.go` and
those of the undo in `undo_state.go`. `go test ./internal/domain/` names the move that differs, then
`make specs` shows which models the new move opens.

Not covered: the job-run states of a pipeline step and the move tables of anything that is not a
run, a pipeline run, a step run or a journal step.

## The pipeline modules

| Module | Holds | Go code |
|---|---|---|
| `PipelineFSM.tla` | `WfStates`, `WfMoves`, `TerminalWfStates`, `WfStep(s, t)` | `validPipelineTransitions`, `ValidatePipelineTransition`, `PipelineRunStatus.IsTerminal` in `internal/domain/pipeline_fsm.go` |
| `StepRunFSM.tla` | `SRStates`, `SRMoves`, `FinalSRStates`, `SRStep(s, t)` | `validStepTransitions`, `ValidateStepTransition` in the same file |
| `StepFSM.tla` | `StepStates`, `StepMoves`, `JournalStep(s, t)` | `stepMoves` in `internal/domain/step_state.go` |

A spec links the module it uses, defines `WfMovesLegal`, `StepMovesLegal` or `JournalMovesLegal`
over its variable, and lists it under `PROPERTIES` in its main configuration.
`TestSpecsPipelineFSMsMatchDomain` derives each table from the Go code (and checks the switch of
`ValidatePipelineTransition` and `ValidateStepTransition` against it), and `TestSpecsUseOneRunFSM`
fails a spec that links one of these modules without checking its steps.

`PipelineFSM.tla` holds the statuses of a pipeline run as the API names them. No model extends
it: [pipelinerun](../pipelinerun/README.md) describes a pipeline run by `runs.state` and
`runs.undo_state`, and `TestPipelineStatusWords` (`internal/domain/run_kind_state_test.go`) checks that
both have the same names and the same moves.

## The wait and approval modules

| Module | Holds | Go code |
|---|---|---|
| `WaitFSM.tla` | `WaitStates`, `WaitMoves`, `FinalWaitStates`, `WaitStep(s, t)` | `domain.EventTriggerStatuses`, the CHECK `run_waits_status_check`, and every `UPDATE run_waits ... SET status` of `internal/`, `cmd/` and the migrations |
| `ApprovalFSM.tla` | `ApprovalStates`, `ApprovalMoves`, `FinalApprovalStates`, `ApprovalStep(s, t)` | the `State` constants of `internal/approvals`, the CHECK `approvals_state_check`, and every `UPDATE approvals ... SET state` |

Neither has a Go move table: each statement guards its own move in its `WHERE`. So
`TestSpecsWaitApprovalFSMsMatchCode` (`internal/domain/specs_waitapprovalfsm_test.go`) derives the table from the
statements. It fails when a statement ends a wait without `status = 'waiting'` or an approval without
`state = 'pending'` in its `WHERE`, when a statement sets a state from a parameter that is not listed in the test
with what it may set, and when the moves of the statements and of the module differ in either direction. The
statements are found by text, so one built in pieces across Go functions can escape it: list such a statement by
hand. `store.Queries.UpdateEventTriggerStatus` moves a wait without the guard and is listed as having no caller
outside tests.

## The failure-reason rule

`FailureReason.tla` holds the reasons and the states that carry one, once: `FailureReasons`,
`RunReasonStates` (failed and dead_letter), `DeadLetterOnlyReasons` (code_changed),
`StepReasonStates` (failed), and the rules `RunReasonOK(s, r)` and `StepReasonOK(s, r)`.
`Runs.tla` extends it and checks `ReasonRule`. `TestSpecsFailureReasonMatchesDomain`
(`internal/domain/specs_failurereason_test.go`) compares the sets with `FailureReasons`, checks
`CheckRunFailureReason` and `CheckStepFailureReason` against the module for every state and every
reason, and compares the sets with the three CHECK constraints of `runs` in migration
`000004_runs.up.sql`, so a reason added to the code, the module or the table alone fails the test.
