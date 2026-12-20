# Event signature

## Promise

- `RefusedOnlyAfterSuccess`: a signed event is refused as a replay only after it started its run, so a
  sender whose request failed can send it again.
- `OneRun`: deliveries of one signature start one run, however they overlap.
- `ClaimOutlivesSuccess`: once the event started its run, the claim stands for its lifetime.

## What each action stands for

| Action | Code |
|---|---|
| `Send` | `triggers.Service.Send` checks the signature, then claims it in the transaction that stores the event. A committed claim answers 401, an open one 409 at once |
| `Commit` | the request transaction commits the claim, the event and its run together |
| `TargetFails` | `triggers.Service.Send` deletes the claim beside the failed outcome and asks for a repeat. `api.handleSendEvents` answers 503 |
| `CommitFails` | the commit in `api.rlsTxMiddleware` fails after the handler answered |
| `Killed` | the process dies and the database rolls the transaction back |

A committed claim still lets through what is left of its own event: targets that no sender reached yet, or that failed
([redelivery](../redelivery/README.md)). The event keeps the signature it was stored under, so the same signature under
another dedupe key is refused, and so is one that finds nothing to do.

An open claim is the pair of advisory locks of its key, which `store.TryAcquireIdempotencyKey` describes:
a delivery that does not get them reads the committed row and never waits for the other request.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/event-signature
everystate EventSignature.tla                                       # exit 0
everystate -config EventSignatureBroken.cfg EventSignature.tla      # exit 12
```

| Broken configuration | What it changes | What breaks |
|---|---|---|
| `EventSignatureBroken.cfg` | the claim commits before the event | a failed commit keeps the claim, and the retry is refused |
| `EventSignatureBrokenHook.cfg` | a rollback hook undoes that claim | a killed process runs no hook |
| `EventSignatureBrokenRefused.cfg` | an overlapping delivery is refused for good | the other delivery may still fail |
| `EventSignatureBrokenIgnored.cfg` | an overlapping delivery does not see the open claim | both start a run |

## Bounds and limits

Two deliveries, each sent up to three times, and one target. The model has no dedupe key and no second
target, so every accepted delivery would start a run: which targets a redelivery tries again is in
[redelivery](../redelivery/README.md), and the dedupe window is in [triggers](../triggers/README.md). The
expiry of a claim and the check of the signature itself are left out.
