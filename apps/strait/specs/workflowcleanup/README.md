# The cleanups of a workflow run

`step.defer` registers cleanups while the run works. When the run ends, a cleanup run of its own carries them out, after the
last call of the run is over.

The trigger `workflow_run_cleanup` of migration `000109_workflow_lifecycle` creates the cleanup run in the move
that ends the parent, due when the lease of its closed attempt ends, and `workflows.cleanupFailed` ends a cleanup run
`failed` when one of its cleanups used up its tries (WFL-Q21).

## Bounds

3 cleanups, a lease of 2, times 0 to 4, 2 faults (a kill of the cleanup call, a lost creation, a call that dies). One
parent that may wait between calls and end `completed`, `failed`, `canceled`, `timed_out` or `dead_letter` (code changed).

## Promises

1. Every end but `code_changed` leaves a cleanup run for what was registered (`EndHasCleanup`, `CleanupEnds`). After
   `code_changed` none runs (`NoneAfterChange`).
2. No cleanup starts beside a call that still has its lease (`CleanupAlone`).
3. Cleanups run in the reverse of the order they were registered in (`ReverseOrder`).
4. A cleanup that finished is never run again, also after a kill (`NoRepeat`). The one under way at the kill runs again,
   with the same key.
5. A cleanup that used up its tries does not stop the others (`EachHasItsTurn`), and the cleanup run then ends `failed`
   (`FailureShows`).
6. A cleanup call starts no step of the run that ended (`NoNewStep`).
7. The end of a cleanup run that leaves a cleanup undone (`failed`, `dead_letter` or `timed_out`), its event `cleanup.failed`
   and its Record entry are one step (`FailureIsTold`). There is one of each, and none for a run that is not a cleanup run,
   that completed, or that a person canceled (`OnlyFailuresAreTold`).

## Rules the code must follow

1. **The move that ends the run creates the cleanup run in its transaction**, whoever ends it: the last call, a cancel, the
   deadline, the sweep of leases. Only one move ends a run, so there is one cleanup run. A unique index on the parent is the second guard.
   A run with no registered cleanup gets none.
2. **The due time is the end of the lease** of the open attempt, read under its lock, or now when no claim is open. The
   cleanup run starts as `scheduled`.
3. **A heartbeat and a save are refused once the run has ended**, and do not renew the lease. Else the call lives on past the
   due time, beside its cleanup.
4. When the last call reports its end after a cancel, the same transaction closes the attempt and sets the due time to now.
5. **`step.defer` is a saved step.** It returns after its row is saved. Its row gets a number that rises inside the run, given
   under the lock of the attempt. Cleanups run from the highest number down. `created_at` does not work: all rows of one
   group commit have the same `now()`.
6. **Each cleanup is a step of the cleanup run**, saved before the next one starts, with its own tries. One that fails for good
   is saved as `failed`, and the next one runs. The cleanup run then ends `failed`. A next try waits before the cleanups
   after it, so one that would start only after the deadline of the cleanup run is not made: that cleanup is `failed`
   at once (`workflows.Saver.Save`). Else the deadline ends the run before the others had their turn.
7. **A cleanup call replays the parent first.** The cleanups are functions inside the customer's code, so the request holds two journals:
   the one of the parent, to build the functions again, and the one of the cleanup run. The client stops the replay at the
   first step that has no row, and never runs it. The request has a flag for this mode.
8. **The transaction that ends the cleanup run writes the event and the Record entry**, also when the deadline timer or the
   lease sweep ends it. An event in a transaction before it can go out twice or for an end that never comes, and one after
   it is lost in a kill.
9. **Only a cleanup run tells.** The run has to be one (`triggered_by` is `cleanup`), not only the error type:
   a customer's function may throw `strait.cleanup_failed` in any run.

## Where the design was not complete

- Rule 7: design.md calls the cleanup run "a normal run" and does not say how it gets its functions, or that it pins the
  version of its parent. If that version is gone and the new code does not fit, the cleanups cannot run: the cleanup run ends
  `dead_letter` with `code_changed`.
- The call of a customer who ignores a lost claim can still overlap with its cleanup. Nothing in Strait can stop that.

## What each action stands for

| Action | Code |
|---|---|
| `Register`, `Beat` | the save of `step.defer`; a save or a heartbeat that renews the lease |
| `Complete`, `Cancel`, `CodeChanged` | the moves that end the run, each firing the trigger `workflow_run_cleanup`: `store.Queries.EndWorkflowCall`, `store.Queries.CancelWorkflowRun`, the deadline |
| `Suspend`, `Wake` | the call ends `waiting`; a wait resolves and a new call claims the run |
| `CreateLater`, `CreateLost` | a cleanup run created after the commit; only in a Broken configuration |
| `Report`, `Dies`, `LeaseOut` | the last call reports its end, dies, or loses its lease |
| `Release`, `Claim`, `Finish`, `CrashClean` | the cleanup run becomes due, is claimed, ends (`workflows.cleanupFailed` when one failed), or loses its call |
| `TellAtEnd` | `store.Queries.PublishCleanupsFailed` and the append of the entries it returns, last in the transaction of the end |
| `GiveUp` | `store.Queries.EndWorkflowCall` or `store.Queries.EndStaleWorkflowCall` moves the cleanup run to `dead_letter` |
| `Deadline`, `CancelClean` | the `run_deadline` timer of `pipelines.TimerDriver`; `store.Queries.CancelWorkflowRun` |
| `Complete("failed")` | a run that is no cleanup run ends failed |
| `TellLater`, `TellFirst` | the event or the entry in a transaction of its own; only in a Broken configuration |
| `Begin`, `EndOne`, `NewStep` | one cleanup starts and is saved; a replay that runs on past the journal, which `workflows.Saver.Save` refuses for a call with the cleanup flag: the flag of the call token, or of the run for a save on a worker stream (`workflows.Saver.saveStream`) |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `WorkflowCleanup.cfg`, `WorkflowCleanupLive.cfg` | the code: 3 cleanups, 2 faults | hold, 19,128 states |
| `WorkflowCleanupBrokenHidesFailure.cfg` | the cleanup run ends `completed` though a cleanup failed | breaks `FailureShows` |
| `WorkflowCleanupBroken.cfg` | due at once, with the call still open | breaks `CleanupAlone` |
| `WorkflowCleanupBrokenLateBeat.cfg` | a heartbeat after the end renews the lease | breaks `CleanupAlone` |
| `WorkflowCleanupBrokenTwoCommits.cfg` | the cleanup run is created after the end | breaks `CleanupEnds` |
| `WorkflowCleanupBrokenByTime.cfg` | the order is a time, equal for rows of one commit | breaks `ReverseOrder` |
| `WorkflowCleanupBrokenSaveAtEnd.cfg` | the cleanups are saved together | breaks `NoRepeat` |
| `WorkflowCleanupBrokenStopAtFailure.cfg` | a failed cleanup ends the cleanup run | breaks `EachHasItsTurn` |
| `WorkflowCleanupBrokenRunsOn.cfg` | the replay does not stop at the end of the journal | breaks `NoNewStep` |
| `WorkflowCleanupBrokenEventLater.cfg` | the event is written after the commit of the end | breaks `FailureIsTold` |
| `WorkflowCleanupBrokenRecordLater.cfg` | the Record entry is written after that commit | breaks `FailureIsTold` |
| `WorkflowCleanupBrokenEventFirst.cfg` | the event is written before the end | breaks `OnlyFailuresAreTold` |
| `WorkflowCleanupBrokenDeadline.cfg` | the deadline ends the cleanup run and tells nobody | breaks `FailureIsTold` |
| `WorkflowCleanupBrokenAnyRun.cfg` | any run that throws `strait.cleanup_failed` tells | breaks `OnlyFailuresAreTold` |

## Run

```sh
cd apps/strait
scripts/check-specs.sh workflowcleanup
```
