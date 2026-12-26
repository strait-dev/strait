# Audited changes

Two changes that must never be stored without the audit event that says so: the approval of a
pipeline step, and the automatic rotation of an API key. A process may die and the database may go
away between any two steps, and a commit may take while its answer is lost. The rotation delivers the
new key to a webhook between two transactions, so a later pass, or one that overlaps on another
engine, meets what the first one left. Three passes and three faults.

A rejected step and an automatic decision of a cost gate take the path of the approval.

## What it promises

- `NoApprovalWithoutEvent`: a decided step has its event.
- `NoMarkWithoutEvent`, `NoEventWithoutMark`: an old key is marked as replaced exactly when the event
  exists, and the one event names the new key that took its place.
- `NeverTwoNewKeys`: at most one new key of a rotation works, however many passes ran.
- `TheReplacementWorks`: the new key that the old one names is never revoked by a rotation.
- `DeliveredKeyGetsItsWindow`: the customer has a delivered key, so the pass that delivered it revokes it only
  after it tried to finish for the whole window. A pass that starts meanwhile still revokes it.

| Configuration | Expected |
|---|---|
| `AuditedChange.cfg` | passes, 30,703 states |
| `AuditedChangeBroken.cfg` | violates `NoApprovalWithoutEvent`: the event is written after the commit, and the process dies between the two |
| `AuditedChangeBrokenRotation.cfg` | violates `NoMarkWithoutEvent`: the same for the rotation |
| `AuditedChangeBrokenLeftKey.cfg` | violates `NeverTwoNewKeys`: a rotation does not revoke the replacement an earlier one left |
| `AuditedChangeBrokenBlindAbandon.cfg` | violates `TheReplacementWorks`: a pass that lost the answer of its commit revokes the key it made official |
| `AuditedChangeBrokenOneTry.cfg` | violates `DeliveredKeyGetsItsWindow`: the finish is tried once, another writer holds the chain, and the pass revokes the key the customer has |

## What each action stands for

| Action | Code |
|---|---|
| `Approve` | `write` (`approvals/decide.go`), and `skipStep` with `cancelApprovalOfStep` (`pipelines/callback_progression.go`, `pipelines/approvals.go`): the event is appended as the last write of the transaction |
| `Start` | `StartAPIKeyRotation` (`store/api_key_rotation.go`), one transaction on the locked old key |
| `Deliver`, `DeliveryFails` | `notifyRotationWebhook` (`scheduler/api_key_rotation.go`) |
| `Finish`, `FinishAnswerLost`, `FinishRefused` | `FinishAPIKeyRotation`, one transaction: the mark, then the event |
| `FinishAgain` | the same for a rotation that is finished already: it answers success and writes nothing |
| `FinishUnanswered`, `WindowEnds` | `finishRotation` (`scheduler/api_key_rotation.go`): an error for which `AuditWriteUnanswered` holds is tried again for `finishRotationWindow` |
| `Abandon` | `AbandonAPIKeyRotation`, tried once |
| `ApproverDies`, `Dies`, `Down`, `Recover` | nothing in the code: a kill and an outage |
| `WriteApprovalEvent`, `WriteRotationEvent` | nothing in the code: they exist only with `Atomic` off |

## What the model leaves out

- A transaction is one step, and a crash before its commit changes nothing. Lock order is in
  [record](../record/README.md): the chain of the project is taken last.
- A user who revokes or rotates the old key during a rotation. The pass then fails to finish and
  revokes its key. If the pass also died, nothing revokes that key: no later pass starts for an old
  key that is revoked or replaced. It shows in the key list as `(auto-rotated)`.
- The old key's grace period and the expiry of both keys.
- That a later pass runs at all: the old key stays due, so the next run of the reaper lists it.
