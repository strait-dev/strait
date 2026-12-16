# One approval

A run waits for a person: people who decide at once or twice, the expiry, one escalation, a cancel of the run, an approver
who loses the right, lost replies and kills.

The code is `internal/approvals` with its SQL in `internal/store` (`approvals*.go`). For the approval of a pipeline
step the run is the pipeline run, and it hears of the end when the step ends in the same transaction
(`pipelines.StepCallback.ApprovalRuns`).

Checked against the code of `v2` (8fdd35dd9) on 2026-12-15: every rule below holds in `DecideApproval`,
`EndApprovals`, `CancelApprovalsOfRuns`, `CancelApprovalOfStep` and `EscalateApprovals`. Each move of `state` is
checked against [common/ApprovalFSM.tla](../common/README.md) (`ApprovalMovesLegal`), whose table a Go test derives
from those statements.

## Bounds

2 people, times 0 to 3 (escalation at 1, expiry at 2), 2 faults (lost replies, restarts), one approval, one run.

## Promises

1. An approval ends once, as `approved`, `rejected`, `expired` or `canceled`, and its end never changes (`OneEnd`). It always ends
   (`Closes`).
2. The end has one Record entry and one event from the moment it is saved (`RecordWithEnd`).
3. The run hears of the end once, and never sleeps on an approval that has ended (`RunHears`).
4. Only a person who may decide at that moment decides (`OnlyApprovers`), and nobody from the expiry time on
   (`NoLateDecision`).
5. One escalation, also after a restart (`OneEscalation`).
6. A person is told that their decision counts only when it does, and hears the same when they send it again
   (`TrueAnswer`).

## Rules the code must follow

1. **One transaction for an end**, in this order: lock the run, update the approval `WHERE state = 'pending'`, insert the
   decision, close the wait and wake the run, add the outbox event, and append the Record entry last, because it locks the
   chain of the project. Decide, expire and cancel all use this order.
2. **An update that changes no row is an answer, not an error.** Read the approval again. If this person made the saved
   decision, answer with it. Else answer `already_decided` with the state. Write no second entry.
3. **A decision also checks `now() < expires_at`** in its `WHERE`. The timer can be late, for example during a change of leader, and
   until it runs the state is still `pending`.
4. **Read the right to decide in the same transaction**, from the tables and not from a cache or the open page. A removed approver
   cannot decide from the commit of the removal on.
5. **The escalation is an update** that sets `escalated_at` `WHERE state = 'pending' AND escalated_at IS NULL`, with its notice as an outbox event in the
   same transaction. A mark in the memory of the scheduler is lost on a restart, which is what today's reminders do.
6. The expiry time is computed once, at the opening, by the database clock.

## Where the design was not complete

- A decision between the expiry time and a late timer (rule 3) is in no plan file. Without it the length of the delay decides whether an expired
  request can still be approved.
- `Closes` holds because every approval of the model has an expiry time. One without (APPR-Q5) ends only with the deadline of its
  run, so one of the two must be set.

## What each action stands for

| Action | Code |
|---|---|
| `Decide` | `approvals.Service.Decide`, whose one statement is `store.Queries.DecideApproval` |
| `Answer` | `approvals.Service.Decide` again, when `DecideApproval` changed no row: it reads `store.Queries.GetApprovalCase` and answers from the rules |
| `Expire`, `Escalate` | `approvals.Service.FireTimers` with `store.Queries.EndApprovals` and `EscalateApprovals`, called for the timer driver by `approvals.Service.FireTaken`; `planTimers` ends an approval as `expired`, or as `approved` when its policy approves on a timeout (`AutoApprove`) |
| `Cancel` | `approvals.Requester.CancelRuns` with `store.Queries.CancelApprovalsOfRuns`, and `CancelStep` for a step an operator moves on |
| `Rest`, `RestLost`, `Restart` | no code: the rest of an end in a later transaction, and a mark in memory, exist only in Broken configurations |
| `Revoke` | a change of `project_member_roles`, `project_roles` or `approval_routes`; `store.Queries.HoldApprovalRights` makes it wait for a decision or come before it |
| `GoOn` | the `approvals.Waker` of the owner of the runs, called through `approvals.Tx` |
| `Tick` | the clock of the database |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `Approval.cfg`, `ApprovalLive.cfg` | the code: 2 people, 2 faults | hold, 897 states |
| `ApprovalAutoApprove.cfg` | the same, with a timeout that approves | holds, 897 states |
| `ApprovalBroken.cfg` | the Record entry, the event and the wake come after the commit | breaks `RecordWithEnd` |
| `ApprovalBrokenNoStateCheck.cfg` | a decision does not check the state | breaks `OneEnd` |
| `ApprovalBrokenLateTimer.cfg` | a decision does not check the time | breaks `NoLateDecision` |
| `ApprovalBrokenOldRights.cfg` | the right was read before the transaction | breaks `OnlyApprovers` |
| `ApprovalBrokenMemoryMark.cfg` | the mark of the escalation is in memory | breaks `OneEscalation` |
| `ApprovalBrokenDoubleClick.cfg` | a repeated decision is answered as if another person had decided | breaks `TrueAnswer` |

## Left out

Who the approvers are: when an edit of the route leaves nobody, the admins are, and the model knows only a person who may or may not
decide. Two decisions for one approval (M2), an edit before the approval, and the delivery of notices, which the outbox does.

## Run

```sh
cd apps/strait
scripts/check-specs.sh approval
```
