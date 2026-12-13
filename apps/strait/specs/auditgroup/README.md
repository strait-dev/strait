# Audit group commit

The worker lifecycle audit events (`worker.connected`, `worker.disconnected`) of the streams of one
node, the committer that appends the ones that are queued in one transaction, and the release of the
streams that wait for them.

```sh
cd apps/strait
everystate -config specs/auditgroup/AuditGroup.cfg specs/auditgroup/AuditGroup.tla
```

## Promises

1. A stream counts as connected only after its entry is in the chain, so no acknowledged event is
   lost to a crash.
2. No event is appended twice, and every entry lands in the chain of its own project.
3. An event submitted after another was released comes after it in the project's chain.
4. Events that joined the queue are appended in the order they joined it.
5. A waiting stream is eventually released (or leaves, or dies with its node): a lone event is
   never held back to fill a batch.

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `AuditGroup.cfg` | the code | holds, 87,878 distinct states |
| `AuditGroupBroken.cfg` | a waiter is released when its batch is taken, before the commit | breaks promise 1: a crash after the release leaves an acknowledged stream with no entry |
| `AuditGroupBrokenLifo.cfg` | the committer takes the newest events first | breaks promise 4 |
| `AuditGroupBrokenFullBatch.cfg` | the committer waits for a full batch | breaks promise 5: a lone event waits for ever |

Bounds: 4 streams (odd ones in project 1, even ones in project 2, so a batch can hold both), batches
of 2, and one crash that ends the node. The code's batch is 256 events.

## What each action stands for

| Action | Code, `internal/api/grpc` unless said |
|---|---|
| `Submit`, `Direct` | `auditGroup.submit`: it queues the event, or appends it itself once the committer has closed |
| `Take`, `Commit`, `Release` | `auditGroup.run`, `auditGroup.commit`: `store.AppendAuditEvents` with the whole batch |
| `Cancel` | the caller's context ends while it waits; its entry may still commit |
| `Shutdown`, `Close` | `Serve` stopping the stream work; `auditGroup.run` closing the queue once it is empty |
| `Crash` | the process dies |

## What it leaves out

- A failed batch. The code retries the events of a failed batch one project at a time and then one
  by one, and a failed event is logged, as it was before the group commit. `store.AppendAuditEvents`
  is all or nothing, so a retry cannot append an event twice.
- The chain itself: heads, hashes and signatures are modelled in [record](../record/README.md).
- Several nodes. Each node has its own committer, and the chain head lock orders their batches.
