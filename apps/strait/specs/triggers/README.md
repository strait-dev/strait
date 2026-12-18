# Triggers

Three parts of the trigger path, each checked on its own (the `Part` constant of
`Triggers.tla`): idempotency keys, debounce, and event fan-out.

## Promises

| Part | Property | Says |
|---|---|---|
| keys | `OneRunPerKey` | one key, one run: no two runs of a key are ever live together, whatever concurrent triggers, rollbacks and killed processes do |
| keys | `LiveRunHoldsKey` | the key of a live run points at that run, so a repeat finds it |
| debounce | `NoTriggerLost` | every accepted trigger is carried by a run or still pending |
| debounce | `OneRunPerBurst`, `FiresAfterQuiet` | a run starts only after the quiet period, carries the newest payload, and no payload is run twice |
| debounce | `BurstEventuallyFires` | a burst ends in a run even when pollers crash |
| events | `OneRunPerEventAndSubscription` | a stored event starts at most one run per subscription |
| events | `OneRunPerDedupeWindow` | a redelivery inside the dedupe window starts nothing twice |

A key is live while its 24 hour window is open, and past it for as long as its run has not
finished. A job run that ended `expired` counts as not finished here.

## Configurations

| Configuration | Model | Expected |
|---|---|---|
| `Triggers.cfg` | three concurrent callers with one key | passes |
| `TriggersDebounce.cfg` | three triggers of one slot, two pollers | passes |
| `TriggersEvents.cfg` | three deliveries of one event to two subscriptions | passes |
| `TriggersBroken.cfg` | the key is read and then written with no row lock | two runs for one key |
| `TriggersBrokenSweep.cfg` | the sweep deletes an expired key whose run has not finished | two live runs for one key |
| `TriggersBrokenDebounceTwoSteps.cfg` | the debounce run and the delete of its row commit separately, and the run takes the row's id | a trigger that arrives between the two is dropped without a run |
| `TriggersBrokenEventNoDedupe.cfg` | every delivery is a new event | one event, two runs |
| `TriggersBrokenEventWindow.cfg` | an event dedupes for longer than its trigger keys live | one event, two runs |

## Bounds

Three callers, three triggers and two pollers, three deliveries and two subscriptions. Time is not
modelled: the quiet period, the 24 hour key window and the dedupe window each end at any moment.

## What each action stands for

| Action | Code |
|---|---|
| `LockKey`, `Decide` | `store.ClaimTriggerKey`, called by `queue.PostgresRunWriter` before it inserts the run and by `runs.Triggerer` for a run that starts waiting; `store.ClaimJobKeys` takes the keys of a batch in key order, by the same rule |
| `CommitKey`, `RollbackKey` | the commit or rollback of that transaction |
| `FinishRun` | any move into a final state |
| `SweepKey` | `store.DeleteExpiredIdempotencyEntries` |
| `Upsert` | `store.UpsertDebouncePending` |
| `ClaimSlot`, `FireAtomically`, `CrashPoller` | `scheduler.DebouncePoller`: `store.ClaimDueDebouncePending`, the run insert and `store.CompleteDebouncePendingInTx` in one transaction |
| `AcceptEvent` | `store.AcceptEvent` |
| `StartRun` | one subscription of `api.handleDispatchEvent`, in its own savepoint |
| `CommitDelivery`, `AbortDelivery` | the request transaction of `POST /v1/events/dispatch` |
| `CloseDedupe`, `AgeEventKey` | the two 24 hour windows. The key's starts when the run is created, after the event's |

## Left out

- Admission: quotas, rate limits and budgets decide whether a trigger is accepted, not how many
  runs an accepted one makes.
- Pipeline targets of an event: they claim a key of their own kind the same way.
- The signature of an event and its replay claim ([event-signature](../event-signature/README.md)).
- The enqueue outbox and batch buffering.
