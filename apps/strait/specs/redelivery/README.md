# Redelivery

Which stored outcomes a redelivery of one inbound event may replace, when the callers differ in
what they may act on.

## What each action stands for

| Action | Code |
|---|---|
| `First` | `api.fanOutEvent` on a new event |
| `Again` | `api.fanOutEvent` on a duplicate: `due` and the `record` guard, `api.dispatchEventSubscription`, `api.dispatchEventToWait` |

`FailureWaitsForAnEntitledCaller`: a failed target stays failed until a caller that may act on it
redelivers. `Guard = FALSE` is the broken form: a caller outside the target's environment, or
short of its trigger scope, records a rejection over the failure and nothing retries it.

Bounds: two targets, a project caller and a restricted one. Not modelled: the dedupe window, run
uniqueness (see `../triggers`), and a delivery that rolls back.

Run: `make specs`.
