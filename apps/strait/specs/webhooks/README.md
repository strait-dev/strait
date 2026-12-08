# Webhook delivery claim model

`Webhooks.tla` models delivery rows claimed with a lease by several nodes. A node claims only what
it can start: a free slot, and a free place in the bulkhead of the row's endpoint host. Outcomes of
several deliveries are written together, each fenced on its claim. The slow host's rows are the
oldest, so a claim by age alone would take them first.

```sh
cd apps/strait
everystate -workers auto -config specs/webhooks/Webhooks.cfg specs/webhooks/Webhooks.tla
```

## Promises

| Property | Meaning |
|---|---|
| `DeliveredWasReceived` | a row is marked delivered only after the endpoint accepted it |
| `DeliveredStaysDelivered` | a late outcome from a lost claim changes nothing |
| `NeverOverTheBulkhead` | one host never takes more than its share of a node |
| `FastEventuallyDelivered` | a host that never answers does not stop another host's deliveries |
| `AllEventuallyDelivered` | when every host answers, every row is delivered despite crashes and expired leases |

## Configurations

| File | Mutation | Result |
|---|---|---|
| `Webhooks.cfg` | the design, slow host hangs | holds, 54,990 distinct states |
| `WebhooksRecovers.cfg` | the design, slow host answers | holds, 33,380 states |
| `WebhooksBroken.cfg` | the claim ignores the bulkhead | slow rows fill every slot and the fast ones wait forever |
| `WebhooksBrokenUnfenced.cfg` | outcomes written without the claim check | a stale failure turns a delivered row back to pending |

## Bounds

2 nodes, 2 slots each, 1 place per host, 2 faults (crashes, expired leases, failed attempts);
3 slow and 2 fast rows (2 and 1 in `WebhooksRecovers.cfg`).

## What each action stands for

| Action | Code |
|---|---|
| `Claim` | `ClaimDueWebhookDeliveries`, `internal/store/webhook_deliveries.go` (which hosts it reaches is modelled in [webhookclaim](../webhookclaim/README.md), and how two nodes never lease one row in [rowclaim](../rowclaim/README.md)); what the node holds per host comes from `dispatcher.fill`, `internal/webhook/dispatcher.go` |
| `Attempt` | `DeliveryWorker.attemptDelivery`, `internal/webhook/event_notify.go` |
| `Write` | `outcomeWriter.write`, `internal/webhook/outcomes.go`; `UpdateClaimedWebhookDeliveries` |
| `Crash`, `Expire` | the process dies, or the claim passes `lease_expires_at` |

## Left out

Retry delays and the attempt limit (a failed row is due at once); dead deliveries; the circuit
breaker, which [webhookbreaker](../webhookbreaker/README.md) models; batching several rows into
one request.
