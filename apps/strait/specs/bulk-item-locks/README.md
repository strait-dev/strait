# Locks of bulk dead letter replays and bulk member assigns

## Promise

Two bulk dead letter replays never deadlock, whatever runs they name and in whatever order. Two bulk
member assigns never deadlock on the member limit and the project admin locks.

## What each action stands for

| Action | Code |
|---|---|
| `Replay` | `api.handleBulkReplayDeadLetterRuns` locks every run row with `store.LockDeadLetterRuns` (ordered by id) before the first item, then replays in the order of the ids |
| `Assign` | `api.handleBulkAssignMembers` takes the member limit lock (`usage.Service.LockCreate`) before the first item |
| `Take` | a row lock (`FOR UPDATE`) or an advisory lock: `store.lockDeadLetter`, the project-wide locks of an enqueue (`usage.Service.Admit`, the rate limit bucket row), `usage.Service.AdmitCreate`, `store.keepOneAdmin` |
| `Commit` | `api.rlsTxMiddleware` commits the request transaction, which releases every lock |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/bulk-item-locks
everystate BulkItemLocks.tla                                       # exit 0
everystate -config BulkItemLocksBroken.cfg BulkItemLocks.tla       # exit 12, NoDeadlock
everystate -config BulkItemLocksAssign.cfg BulkItemLocks.tla       # exit 0
everystate -config BulkItemLocksAssignBroken.cfg BulkItemLocks.tla # exit 12, NoDeadlock
```

`BulkItemLocksBroken.cfg` replays in the order of the ids and locks nothing first: two replays that
share some of their runs still deadlock, through the project lock the first item keeps.
`BulkItemLocksAssignBroken.cfg` takes the member lock at the item that adds a member.

## Bounds and limits

Three requests of two items over three runs. A rolled back item releases what it took itself and
nothing taken before the first item, which only removes waits, so it is left out. A wait longer than
the lock timeout answers a retry and is left out too.
