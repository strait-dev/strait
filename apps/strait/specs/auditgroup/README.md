# Audit group commit

The worker lifecycle audit events (`worker.connected`, `worker.disconnected`) of the streams of one
node, the committer that appends the ones that are queued in one transaction, and the release of the
streams that wait for them. The database can go away and come back meanwhile.

```sh
cd apps/strait
everystate -config specs/auditgroup/AuditGroup.cfg specs/auditgroup/AuditGroup.tla
```

## Promises

1. A stream that is told its entry is stored has it in the chain, so no acknowledged event is lost to a
   crash.
2. No event is appended twice, also when a commit was stored and its answer lost, and every entry lands
   in the chain of its own project.
3. An event submitted after another was released comes after it in the project's chain.
4. Events that joined the queue are appended in the order they joined it.
5. A waiting stream is eventually released, or told to go on without its entry, or leaves, or dies with
   its node. A lone event is never held back to fill a batch, and a database that never comes back holds
   no stream.
6. An outage loses no event. One leaves memory only into its chain or, whole, into the log, and into
   the log only when the node stops with the database away or the event finds the queue full. What waits
   is stored once the database is back.
7. The queue is bounded.

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `AuditGroup.cfg` | the code | holds, 931,342 distinct states |
| `AuditGroupBroken.cfg` | a waiter is released when its batch is taken, before the commit | breaks promise 1: a crash after the release leaves an acknowledged stream with no entry |
| `AuditGroupBrokenLifo.cfg` | the committer takes the newest events first | breaks promise 4 |
| `AuditGroupBrokenFullBatch.cfg` | the committer waits for a full batch | breaks promise 5: a lone event waits for ever |
| `AuditGroupBrokenGiveUp.cfg` | the committer gives up a batch that meets an outage | breaks promise 6: what the code did before it held its events |
| `AuditGroupBrokenWaitOutage.cfg` | streams wait for their entry during an outage too | breaks promise 5: a cleanup hangs until the database is back |
| `AuditGroupBrokenNoIds.cfg` | an event gets a new id with every try | breaks promise 2: a commit whose answer was lost is stored again |

Bounds: 4 streams (odd ones in project 1, even ones in project 2, so a batch can hold both), batches
of 2, a queue of 3, one outage, and one crash that ends the node. The code's batch is 256 events and its
queue 16,384.

## What each action stands for

| Action | Code, `internal/workers` unless said |
|---|---|
| `Submit`, `SubmitFull`, `Direct` | `auditGroup.submit`: it queues the event, loses it when the queue is full in an outage, or appends it itself once the committer has closed |
| `Hold` | `auditGroup.submit` returns `errAuditHeld`: the stream goes on and its event stays queued |
| `Take`, `Commit`, `Release` | `auditGroup.run`, `auditGroup.commit`: `store.AppendAuditEvents` with the whole batch |
| `GoAway`, `ComeBack`, `FindAway` | the database, and `store.HoldForAuditDatabase` with `auditGroup.noteAnswer` |
| `BudgetOver` | the shutdown budget ends the commits: `auditGroup.lose` for what is left |
| `Cancel` | the caller's context ends while it waits; its entry may still commit |
| `Shutdown`, `Close` | `Serve` stopping the stream work; `auditGroup.run` closing the queue once it is empty |
| `Crash` | the process dies |

## What it leaves out

- A failed batch. The code retries the events of a failed batch one project at a time and then one
  by one, and an event the Record refuses is logged whole and counted. `store.AppendAuditEvents`
  is all or nothing.
- A database that accepts connections and does not answer. The code treats it as away once a single
  event ran out of time too.
- Refused streams. They submit nothing: `StreamTasks` submits after its last refusal.
- The chain itself: heads, hashes and signatures are modelled in [record](../record/README.md).
- Several nodes. Each node has its own committer, and the chain head lock orders their batches.
