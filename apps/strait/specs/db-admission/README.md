# Database admission slots

## Promise

The API runs at most `Limit` requests of a class at once. A slot is never lost and never counted
for a request that no longer holds one, whatever order the grants, the releases and the ends of
waits come in.

## What each action stands for

| Action | Code |
|---|---|
| `Arrive` | `dbAdmissionGate.acquire`, with nobody in the line and `inflight < limit` |
| `Enqueue` | `dbAdmissionGate.acquire`, appending a `dbAdmissionWaiter` to the lane's queue |
| `ShedEarly` | `dbAdmissionGate.acquire`, when the wait is zero, when `drainLocked` is over the wait, or when the line holds `maxQueuePerSlot` requests for each slot |
| `Pump` | `dbAdmissionGate.pump`, from a release and from the 2 ms recheck timer |
| `EndWait` | the timer or the context of a waiting `acquire`, which removes its waiter from the queue under the lane lock, or finds `admitted` set and keeps the slot |
| `Release` | `dbAdmissionTicket.Release` or `withdraw`, once: when the transaction of a write gives its connection back or the write lends its slot (`dbSlot.lend`), after which its first statement arrives again; when the response of another request starts or its handler returns; or right after the grant for a step save of a workflow (`isWorkflowStepSave`), which waits in the group commit of the Saver |

## Checks

```sh
everystate -config DbAdmission.cfg DbAdmission.tla                       # passes
everystate -config DbAdmissionBroken.cfg DbAdmission.tla      # exit 12, SlotsConserved
```

- `DbAdmission.cfg` is the code. A wait that ends after `pump` granted the slot keeps it
  (`waiter.admitted`), so the count of slots in use always equals the requests that hold one.
- `DbAdmissionBroken.cfg` lets a wait that ends after the grant shed the request
  without giving the slot back. The lane then counts a slot for a request that never runs, and
  the class loses a slot for good.

## Assumptions

- The lane lock makes each action atomic. The code takes it for every change to `inflight`, the
  queue and `admitted`.
- The pool occupancy check (`stats.AcquiredConns`) only delays a grant and is left out: it can
  keep a slot from being granted, never grant one more.
- When a line turns a request away is a matter of time and length, so the model allows it at any moment with
  somebody ahead. It holds for every wait and line bound, those of the analytics pool (2 s, 32 in line for each
  slot) included.
- The model has one class. A read and a write lane share nothing but the pool.
