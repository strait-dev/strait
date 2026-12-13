# projectturns

The claims of the route that the HTTP jobs of every project share. PgQue gives a consumer its next batch
only when the last one is acked, so the ready event of a run that comes after a project with a backlog
waits for the whole batch. A claim of a batch that lasts therefore looks ahead: it takes queued runs of
the projects the batch has nothing of straight from `runs`, and the projects take turns.

A run looked up this way keeps its ready event in the log, and the event is read again later. The model
checks that this starts no run twice and loses none, and that a run of another project is passed by a few
runs of the backlog and not by all of it.

## Promises

| Name | Meaning |
|---|---|
| `OneHolder` | a run is executed by one claim at a time, whether its event or a look found it |
| `EventKept` | every queued run has an event still to be read, so a process that dies with looked up runs in memory loses none |
| `PassedBounded` | a waiting run of the quiet project is passed by at most `Bound` runs of the backlog, however long that is |
| `RunMovesLegal` | every step of the run state is an edge of the table in `internal/domain`, taken from [RunFSM](../common/README.md). `new` is a run not queued yet and `done` one that completed or failed |

## Run it

From `apps/strait`:

```sh
everystate -workers auto specs/projectturns/ProjectTurns.tla                                                    # passes
everystate -workers auto -config specs/projectturns/ProjectTurnsBacklog.cfg specs/projectturns/ProjectTurns.tla # passes
```

| Configuration | What it checks or takes away | Result |
|---|---|---|
| `ProjectTurns.cfg` | two processes, runs queued a second time, one crash | passes |
| `ProjectTurnsBacklog.cfg` | one process, a backlog of five runs, one crash: `PassedBounded` | passes |
| `ProjectTurnsBroken.cfg` | no look ahead, as the claim was before | fails `PassedBounded` |
| `ProjectTurnsBrokenUnchecked.cfg` | a claim that trusts its event and does not check the run's state and generation | fails `OneHolder` |
| `ProjectTurnsBrokenTakesEvent.cfg` | a look that takes the run's event out of the log | fails `EventKept` |

`PassedBounded` is not in `ProjectTurns.cfg`: its backlog is shorter than any bound two processes keep.

## What each action stands for

| Action | Code |
|---|---|
| `Queue` | an enqueue: the run and its ready event commit together |
| `Receive` | `PgQueQueue.receiveBatch` (`internal/queue/pgque_batch.go`): a process reads the consumer's open batch, or the next one |
| `Look` | `PgQueQueue.lookAhead` (`internal/queue/pgque_turns.go`), which `takeSlice` asks for while the batch has more events than the claim |
| `MayTake` | `takeTurns` and `takeFirst` (`internal/queue/pgque_turns.go`): the projects take turns, and a claim looks ahead before it goes on once a look is due |
| `Claim` | `PgQueQueue.claimBatch` (`internal/queue/pgque_claim.go`): the claim statement moves a run only while it is queued at the generation of its event |
| `Ack` | `PgQueQueue.finishBatchReservation`: the batch is acked when no event of it is left, and what was looked up for it is dropped |
| `End` | the run finishes, or is queued again with a new generation and event: a retry, or the reaper's move of a run whose process died |
| `Crash` | a process dies and its memory with it |

## Bounds

`ProjectTurns.cfg`: two processes, two runs of one project and one of another, each queued at most twice, one
crash. `ProjectTurnsBacklog.cfg`: one process, five runs and one, queued once, one crash.

## Left out

Slices of more than one run, so the bound is in claims and not in runs. Time: the code looks after 10 ms and
then every 10 to 40 ms, and the model after a number of claims. Limits, pauses and parking
([returnbatch](../returnbatch/README.md)), the order of the runs of one project, and the process partitions,
whose claims name one project and never look ahead.
