# approvals

Asks a person to say yes or no before something goes on, and waits for the answer. A pipeline step
or a held action asks; the module picks who answers, tells them, takes the first valid answer, and
ends the wait when the time is up or the run ends. The API lists and answers approvals and manages
their routes and settings. Approval steps and cost gates of pipelines ask today; no held action does
yet.

## Interface

`New(Config)` returns a `Service`:

- `RequestAction(ctx, q, scope, request)` creates an approval in the caller's transaction. Asking
  again for the same action returns the approval that exists.
- `Decide(ctx, scope, actor, answer)` answers one. A repeat by the same person, with the same
  idempotency key or the same verdict, returns the first answer with `Repeated` set.
- `FireTimers(ctx, tx, timers)` applies the timers that came due. `Handles(timer)` picks them.
  `TimerKinds` and `FireTaken` are the same for the timer driver (`pipelines.TimerOwner`).
- `OfStep(ctx, scope, runID, stepRunID)` names the approval of a pipeline step.
- `Get(ctx, scope, actor, id)` and `List(ctx, scope, actor, filter)` return approvals as the actor
  sees them, with what they may answer now. An admin sees every approval. Others see those they may
  answer, asked for, are acted for in, or answered.

- `Routes`, `Route`, `SaveRoute`, `ArchiveRoute`, `Settings` and `SaveSettings` read, check and
  store a project's choices. Saving and archiving are also functions of the package, on given
  queries.

`NewRequester(channels...)` returns a `Requester`, the half of the module that `internal/pipelines`
calls inside its own transaction. `RequestStep` asks for a step, `CancelRuns` cancels the approvals of
runs that end, and `CancelStep` cancels the one of a step an operator moved on by hand. Each returns
the Record entries of what it did, which the caller appends as the last write of its transaction.

`CheckApprovers` refuses a list of approvers no step may name. `ReasonCodes` returns the built-in codes of a verdict.

Errors: `ErrApprovalNotFound`, `ErrNotApprover`, `ErrAlreadyDecided`, `ErrExpired`,
`ErrUnknownReasonCode`, `ErrInvalidEdit`, `ErrInvalidRoute`, `ErrInvalidRequest`,
`ErrInvalidSettings`, `ErrRouteNotFound`, and those of `access` for a caller without the permission.

## Hides

The route rule, who counts as an approver now, the order of the locks, how an escalation adds time,
and what each end writes.

## Seams

- `Runs` and `Tx`: the owner of the runs, which gives the transaction, locks runs and wakes them.
  `pipelines.StepCallback.ApprovalRuns` is the one of pipelines: it ends the step and starts what
  follows in the transaction of the answer. The tests have a fake that owns a table of runs.
- `Channel`: `Dashboard` takes answers and needs no message, `Notifications` sends notices to the
  notification channels of the project and takes none, and the tests have a fake that takes
  answers. Real.

## Edges

Imports `access`, `record`, `store` and `domain`. Imported by `internal/rest`, `internal/pipelines` and
`cmd/strait`.

## Data

| Table | Holds |
|---|---|
| `approvals` | one row per action or step that asked, with its first approvers and its times |
| `approval_decisions` | the answer of a person |
| `approval_routes` | who answers for a tool, a risk tier or a tag; archived, never deleted |
| `approval_settings` | self approval and the project's own reason codes |

Writes `timers` (kinds `approval_expiry` and `approval_escalation`), `notification_deliveries`, the
Record, and the events `approval.created`, `approval.state_changed` and `approval.escalated` to
`event_outbox`. Reads `project_member_roles`, `project_roles`, `org_members` and `notification_channels`. The SQL
is in `internal/store` (`approvals*.go`).

## How it works

1. A request takes the most specific route: tool, then risk tier, then tag, then the highest
   priority, then the lowest id. With no route the project's admins answer. One statement writes the
   approval, its timers and its event. The expiry and the escalation are computed there, once, by
   the database clock. A pipeline step names its approvers itself; with none, every member who may
   approve can answer. It has no escalation list: at half of its timeout the channels are reminded once,
   with `escalated_at` as the mark. A route with the timeout outcome `escalate` escalates at its timeout and
   expires at twice its timeout.
2. An answer reads the approval together with the person's permissions, and checks the permission
   first: without it the refusal is the same whether or not the approval exists. Then one
   transaction locks the run, holds the person's role and the route, and stores the answer in one
   statement that checks that the approval waits, its time has not passed, and the person still has
   the permission and is an approver. It writes the notices, wakes the run, and appends to the
   Record last. In the transaction of a request this is seven round trips, one of them the wake
   (`TestDecideRoundTrips`): statements nobody reads an answer of travel with the next one or with
   the commit.
3. The timer driver calls `FireTaken`, which takes the timers and applies them in one transaction. It locks the runs,
   then the approvals, and does what the times in the rows ask for: expire, approve (a cost gate
   only), or escalate.
4. A run that ends cancels its approvals in its own transaction.

States: `pending` moves once to `approved`, `rejected`, `expired` or `canceled`.

## Invariants and gotchas

- The order of the locks is run, rights, approval, Record. The answer, the timer and the end of a
  run all take the run first, so exactly one ends the approval and none waits for another in a
  circle.
- `Tx.Wake` is called once per approval, in the transaction that ends it, and not for a canceled
  one.
- The timer driver fires approval timers in a transaction of their own, so they never share locks
  with those of pipelines. A timer that fails is delayed, up to five minutes at a time, for as long
  as it fails: a dead letter would leave an approval that never ends.
- Nobody answers from the expiry on, whatever the timeout does, even when the timer is late. How
  late it is then decides nothing.
- The right to decide is read from the tables, not from a cache, in the transaction of the answer,
  which holds the rows it read. A removal from the project or from the route either committed
  before and is seen, or waits for the answer. The scopes of a key are those of its request.
- A waiting approval keeps its approvers and times when its route is edited. Somebody the route no
  longer names cannot answer from that moment, and somebody it adds cannot answer the old ones. If
  an edit leaves nobody who can answer now, the admins of the project can, until somebody can again,
  for example after the escalation. A person counts by id and by role, so a route that names the
  same approver in the other way still has one.
- The admins of the project also answer a pipeline step when everybody it names has left: no member by id or
  by role, and no manager of the organization. A key or a machine in its list cannot leave, so it keeps them out.
- The statement that deletes a run, by retention or with its job or pipeline, deletes its approvals and
  their decisions (`deleteApprovalsOf` in `internal/store`). The Record keeps its entries. A timer left
  of a deleted approval finds nothing when it fires.
- An approval with no expiry ends only with an answer or with its run.
- The refusal of a person who is no approver reads exactly as a missing approval, and matches both
  `ErrNotApprover` and `ErrApprovalNotFound`. The attempt is in the Record, which takes a write, so
  it is slower than a missing one.
- A caller whose own transaction is rolled back with a refusal, as a request of the API is, would
  lose that entry with it. It sets `Config.CallerRecordsRefusals` and writes the entry after.
- An owner or admin of the project's organization sees and answers approvals as every admin of the
  project does, whatever project role they also hold (the higher of the two wins), and is held to the same rules, self approval
  included. This is the one place an organization role counts in a project. The managers of another
  organization never count. Their place in the organization is read and held like a role.
- A held action takes an answer from a person only. A pipeline step also takes a key or a machine
  with the permission. A run token or a stream token never answers.
- The person who asked, or whom the run acts for, may reject and may not approve, unless the project
  allows it. This applies when the request names them. The write reads the setting again and holds it, so turning
  it off either refuses the approval or waits for it.
- `any:member` and `any:admin` are approver entries of the module itself. A caller cannot name them.
- `RequestAction`, `RequestStep` and `CancelRuns` append to the Record, which locks the end of the
  project's chain. Call them after the other locks of the transaction.
- A channel that returns an error rolls the change back. A channel that talks to the outside writes
  a row and sends it after the commit.
- The note of an answer is kept with the decision only. The Record cannot be edited, so it does not
  hold free text.
- Edit then approve is always refused: no subject has an input to edit yet.

## Testing

Unit tests cover the rules: routes, answers and what the clock asks for. `*_integration_test.go`
runs on PostgreSQL as the application role, with a statement that names no tenant failing.
`crash_test.go` (`-tags crash`) runs the test binary as a child that kills itself before or after a
commit. Scenario ID prefix: `APPR`.

## Changing it

- A new end of an approval needs its state in the table's check, its place in `planTimers` or
  `Decide`, a Record action, and a look at the lock order.
- A new channel that takes answers joins `TestChannelContract`.
- A new reason code must not collide with a code a project may have added.
