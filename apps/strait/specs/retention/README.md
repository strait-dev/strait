# Run retention

## Promise

Retention never deletes an unfinished run, a trigger that repeats an idempotency key inside its
window never starts a second run, and an unfinished run keeps the row that deduplicates its ready
event. A deleted run leaves no journal row behind, and dropping a day partition of the journal never
takes a step of a run that still exists.

No event is deleted before the analytics export read it (`NoEventLostToTheExport`).
`RetentionFixedEvents.cfg` checks this for the sweep of events, which waits for the export.

## What each action stands for

| Action | Code |
|---|---|
| `Finish` | a run reaches a final state and gets `finished_at` |
| `Replay` | only when the in-place replay constant is on, a mutation: the dead-letter requeue in place an earlier version of the code did. The code now creates a new run without the key (`JobKind.Replay`, `internal/runs/job_kind.go`), so the first run stays final |
| `Pick` | `store.ListRetentionProjects`, outside a transaction |
| `Delete` | `store.DeleteRetainedRuns`: the rule is applied by the statement that locks the runs |
| `Trigger` | a trigger with the same key: `store.GetRunByIdempotencyKey`, else a new run |
| `SweepEngine` | `store.SweepReadyEvents` |
| `Save` | a step save of a workflow run (`store.SaveWorkflowSteps`), into the day partition of the run id or the default one |
| `DropDay` | `store.DropEmptyWorkflowJournalPartitions`, from the daily `scheduler.PartitionEnsurer` |
| `Receive` | an inbound event is stored |
| `Export` | `store.MarkOutboxExported`; an outage is this step not happening |
| `StartSweep` | the start of `deleteEvents`, `internal/scheduler/retention.go`, which reads `store.AnalyticsExportLagging` (`waitsForExport`) as `deleteRuns` does, and the time of the pass |
| `DeleteEvent` | `store.SweepRetainedEvents`, one batch, with the age counted at the time of the pass |
| `EndSweep` | the end of the pass |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/retention
everystate Retention.tla                                       # exit 0
everystate -config RetentionBroken.cfg Retention.tla           # exit 12, OneRunPerKeyWindow
everystate -config RetentionBrokenNoRecheck.cfg Retention.tla  # exit 12, OnlyFinishedRunsDeleted
everystate -config RetentionBrokenReplayInPlace.cfg Retention.tla # exit 13, RunMovesLegal
everystate -config RetentionBrokenJournalLeft.cfg Retention.tla  # exit 12, NoOrphanJournal
everystate -config RetentionBrokenDropFullDay.cfg Retention.tla  # exit 12, NoStepLost
everystate -config RetentionFixedEvents.cfg Retention.tla        # exit 0, 48,068 distinct states
everystate -config RetentionBrokenNoEventGate.cfg Retention.tla  # exit 12, NoEventLostToTheExport
everystate -config RetentionBrokenEventCutoff.cfg Retention.tla  # exit 12, NoEventLostToTheExport
everystate -config RetentionBrokenShortEvents.cfg Retention.tla  # exit 12, NoEventLostToTheExport
```

The broken configurations remove one guard each:

- `RetentionBroken.cfg` drops the key window floor. A project that keeps runs for less than the
  window deletes the run, and the same key starts it again.
- `RetentionBrokenNoRecheck.cfg` deletes the runs it chose earlier without looking again, with the
  in-place replay switched on. A replay queues the run in between, and the delete removes a queued
  run. With the code's replay (a new run) no move leaves a final state, so the recheck is defence
  in depth and the main configuration passes without it.
- `RetentionBrokenReplayInPlace.cfg` switches the in-place replay on and checks `RunMovesLegal`:
  `dead_letter` to `queued` is not an edge of `runMoves`.
- `RetentionBrokenJournalLeft.cfg` deletes the run without its journal rows, as `runDeleteSQL` did
  before `workflow_run_steps` was one of `sweepRunSideTables`: the rows of a deleted run stay.
- `RetentionBrokenDropFullDay.cfg` drops a day partition without checking that it is empty, and takes
  the saved steps of a run that is still open.
- `RetentionBrokenNoEventGate.cfg` deletes events without asking how far the export is behind, as the
  code once did. An outage longer than the retention loses events.
- `RetentionBrokenEventCutoff.cfg` asks, and then counts the age on the clock of the delete. A pass that stops
  between the two deletes an event that was young when it asked. So `SweepRetainedEvents` takes the time of the
  pass as an argument, and does not use `now()`.
- `RetentionBrokenShortEvents.cfg` keeps events for less time than the export may be behind. The code
  allows 7 to 30 days and 6 hours, so it is safe as long as the lowest setting stays above the lag.

## Bounds and limits

One key, one run and six ticks of time, with a key window of two ticks and an engine window of
three. Of the child rows only the journal is modelled, as whether the run has rows and where they
sit; the other child tables (`sweepRunSideTables`, and `workflow_cleanups`, whose row goes with the
parent or the cleanup run) are deleted by the same statement and follow `JournalWithRun`; the batch size and the export check of runs are outside the model. One event, kept for 3 ticks, with an export that may be 1 tick behind. The partitions of the outbox are outside too: `PruneOutbox` checks every row under the lock that drops them. A job's
payload deduplication and rate limit windows are floors of the same shape as the key window and are
not modelled separately.

## Run moves

`RunMovesLegal` checks every step of the run state against the move table of `internal/domain`, taken from [RunFSM](../common/README.md). `run` takes `queued` as it is and `final` for any final state; `gone` is the delete, taken only from `final`.
