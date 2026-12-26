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

### Pause, approval and delete

`WebhooksFixed.cfg` adds the three controls. The operator can pause every
delivery. A delivery to a URL that a project admin has not approved waits. The delete of a subscription
cancels its pending deliveries in the same transaction. The slow rows belong to one subscription with a new URL.

| Property | Meaning |
|---|---|
| `PausedAreNotSent`, `UnapprovedAreNotSent`, `DeletedAreNotSent` | no request leaves for a row that was claimed while it was paused, not approved, or after its subscription was deleted |
| `AttemptsWereSent` | a row never has more attempts than requests that left for it, so waiting costs none |
| `DeleteLeavesNothingPending` | after the delete no row of the subscription is pending, whatever a late outcome says |
| `EveryRowSettles` | once the pause is lifted, every row is delivered or canceled, or waits for an approval |

**A delivery that was claimed just before the pause or the delete can still leave after it.** A check
right before the send makes that time shorter and cannot end it. Two things follow for the code:

- the claim reads the pause in its own statement and cannot find a row that waits for an approval, and the delete
  cancels claimed rows too and takes their claim off. A row left to its node goes back to pending when the send fails, and is then sent again
  (`WebhooksBrokenDeleteClaimed.cfg`);
- a request in flight when the subscription goes must still be signed. The node signs with the secret it read
  before the delete, and cancels the delivery when there is no secret to read. The model does not show the signature.

## Configurations

| File | Mutation | Result |
|---|---|---|
| `Webhooks.cfg` | the design, slow host hangs | holds, 54,990 distinct states |
| `WebhooksRecovers.cfg` | the design, slow host answers | holds, 33,380 states |
| `WebhooksBroken.cfg` | the claim ignores the bulkhead | slow rows fill every slot and the fast ones wait forever |
| `WebhooksBrokenUnfenced.cfg` | outcomes written without the claim check | a stale failure turns a delivered row back to pending |
| `WebhooksFixed.cfg` | the design with pause, approval and delete | holds, 467,370 states |
| `WebhooksBrokenPauseAttempt.cfg` | a paused row is claimed and handed back as a failed attempt | the pause uses up attempts |
| `WebhooksBrokenPauseIgnored.cfg` | the claim does not look at the pause | a paused row is sent |
| `WebhooksBrokenApproval.cfg` | the claim does not look at the approval | a request goes to a URL nobody approved |
| `WebhooksBrokenDeletePending.cfg` | a delete leaves the rows pending | they are sent after the delete |
| `WebhooksBrokenDeleteClaimed.cfg` | a delete cancels only rows with no claim | one whose send fails is sent again after the delete |

## Bounds

2 nodes, 2 slots each, 1 place per host, 2 faults (crashes, expired leases, failed attempts);
3 slow and 2 fast rows (2 and 1 in `WebhooksRecovers.cfg` and with the controls). One pause. Safety of
`WebhooksFixed.cfg` also held with 3 faults (4,729,623 states).

## What each action stands for

| Action | Code |
|---|---|
| `Claim` | `ClaimDueWebhookDeliveries`, `internal/store/webhook_deliveries.go` (which hosts it reaches is modelled in [webhookclaim](../webhookclaim/README.md), and how two nodes never lease one row in [rowclaim](../rowclaim/README.md)); what the node holds per host comes from `dispatcher.fill`, `internal/webhook/dispatcher.go` |
| `Attempt` | `DeliveryWorker.attemptDelivery`, `internal/webhook/event_notify.go` |
| `Write` | `outcomeWriter.write`, `internal/webhook/outcomes.go`; `UpdateClaimedWebhookDeliveries` |
| `Crash`, `Expire` | the process dies, or the claim passes `lease_expires_at` |
| `Pause`, `Lift` | `PauseDeliveries`, `ResumeDeliveries`, `internal/store/delivery_pause.go`; the claim asks `deliveries_paused()` |
| `Approve` | `ApproveWebhookURL`, `internal/store/webhook_url_review.go` |
| `Delete` | `DeleteWebhookSubscription`, `internal/store/webhook_subscriptions.go` |

## Left out

Retry delays and the attempt limit (a failed row is due at once); dead deliveries; the circuit
breaker, which [webhookbreaker](../webhookbreaker/README.md) models; batching several rows into
one request. With the controls: a delivery that is created while its subscription is deleted, which the node
cancels when it finds no secret; a subscription that is off or has another address when the node reads it before the
send, which the node settles without a request or an attempt (a canceled row, or a row put back for the new address); turning the review on, which approves the URLs in use in the same transaction;
and how a row that waits is kept out of the claim, which [webhookreview](../webhookreview/README.md) models.
