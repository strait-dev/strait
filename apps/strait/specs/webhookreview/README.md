# Webhook URL review model

`WebhookReview.tla` models the approval of a webhook URL while transactions write deliveries to it. A
delivery to a URL nobody approved is written without a due time, so no claim finds it. The approval gives
every such delivery a due time. A delivery that is written at the same moment must not stay behind.

```sh
cd apps/strait
everystate -workers auto -config specs/webhookreview/WebhookReview.cfg specs/webhookreview/WebhookReview.tla
```

## Promises

| Property | Meaning |
|---|---|
| `NothingLeavesEarly` | no delivery is due before the approval of its URL is committed |
| `NothingStaysHeld` | once the approval is committed, no committed delivery waits |
| `EveryDeliveryIsDue` | every delivery that is written becomes due |

The writer looks at the approval without a lock. Only when the URL looks unapproved does it take the
shared side of the project's lock and look again. The approval releases the backlog without a lock first,
then takes the exclusive side, and releases what was written since. Projects that never turn the review on,
and URLs that are approved, take no lock.

## Configurations

| File | Mutation | Result |
|---|---|---|
| `WebhookReview.cfg` | the design | holds, 1,091 distinct states |
| `WebhookReviewBroken.cfg` | the writer and the approval share no lock | a delivery written during the approval waits forever |
| `WebhookReviewBrokenOneLook.cfg` | the writer does not look again under the lock | it waits for the approval to commit and then holds the delivery back anyway |
| `WebhookReviewBrokenOnePass.cfg` | the approval does not look again under the lock | a delivery committed between the first pass and the lock waits forever |

## Bounds

3 writers with one delivery each, one URL of one project, and one approval that may fail and be asked again.

## What each action stands for

| Action | Code |
|---|---|
| `Look`, `LockShared`, `Check` | `webhook_delivery_await_approval`, the trigger on `webhook_deliveries` |
| `Commit`, `Abort` | the transaction that writes the delivery: the relay, the end of a run, a retry or a replay |
| `FirstPass`, `LockExclusive`, `SecondPass` | `releaseWaitingWebhooks`, `internal/store/webhook_url_review.go` |
| `CommitApproval`, `AbortApproval` | the transaction of `ApproveWebhookURL` |

Turning the review off runs the same steps for every URL of the project, with the delete of the setting as
its decision.

## Left out

The claim and the send, which [webhooks](../webhooks/README.md) models, the delete of the subscription, which
cancels a waiting delivery under its row lock, the change of its address, which moves a pending delivery and has the
trigger look at it again as at a new one (the `Look`, `LockShared` and `Check` of a writer), and turning the review on: a delivery that is written before
that commits does not wait, and its URL is approved with the others when it is already committed.
