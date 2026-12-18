# Webhook claim model

`WebhookClaim.tla` models what one node claims when two endpoints hang and always hold older due
rows than a healthy one. The lease and the outcomes are modelled in [webhooks](../webhooks/README.md).

```sh
cd apps/strait
everystate -workers auto -config specs/webhookclaim/WebhookClaim.cfg specs/webhookclaim/WebhookClaim.tla
```

## Promises

| Property | Meaning |
|---|---|
| `HealthyHostIsServed` | a host behind an older backlog of hanging hosts is still claimed |
| `SlowHostsCannotFill` | fewer hanging hosts than reserved slots never hold every slot |
| `NeverOverTheSlots`, `NeverOverTheBulkhead` | the node and each host stay within their limits |
| `WaitingRowsAreNotClaimed` | a claim takes nothing while deliveries are paused, and no row whose URL waits for an approval (`WebhookClaimFixed.cfg`) |

A row that waits for an approval has no due time, so it is in none of the indexes the claim reads, and a
long backlog of them does not push the other hosts out of the window.

## Configurations

| File | Mutation | Result |
|---|---|---|
| `WebhookClaim.cfg` | the design | holds, 24 distinct states |
| `WebhookClaimBroken.cfg` | the claim reads only the window of oldest due rows | one host's backlog fills the window and the others are never read |
| `WebhookClaimBrokenFixedStart.cfg` | every walk starts at the same host | hosts past the walk's length are never visited |
| `WebhookClaimFixed.cfg` | the design with a pause and a host that waits for an approval | holds, 36 states |
| `WebhookClaimBrokenApproval.cfg` | the claim does not look at the approval | a row whose URL waits is claimed |
| `WebhookClaimBrokenPause.cfg` | the claim does not look at the pause | a row is claimed while paused |
| `WebhookClaimBrokenNoReserve.cfg` | no slot is kept for a host holding none | two hanging hosts take every slot |

## Bounds

3 hosts, 6 slots, 3 per host, 3 reserved, a walk of 1 host. Liveness assumes that claims keep
happening and that every start position keeps being drawn, which a uniform random start gives with
probability 1. No request has to finish.

Left out: ages inside a host's backlog, leases, several nodes (how they lease rows without
skipping locked ones is [rowclaim](../rowclaim/README.md)), and a window that spans several hosts, which the claim treats like one.

## What each action stands for

| Action | Code |
|---|---|
| `Claim(s)` | `webhook_claim_candidates` and `store.ClaimDueWebhookDeliveries`; `s` is the `Start` the dispatcher draws |
| `Finish(h)` | `dispatcher.release` freeing a slot |
| `Pause`, `Lift` | `PauseDeliveries`, `ResumeDeliveries`; `webhook_claim_candidates` asks `deliveries_paused()` first |
