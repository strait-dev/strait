# workflows

Owns code-first workflows: the registration of the workflows of one build at one customer endpoint, the trigger
that creates a workflow run, and the engine that calls the code of a run, saves the steps the code reports, and
ends each call by moving the run. A workflow run is a row of the table of runs with kind workflow, pinned to the
code version that was current when it was triggered. A call has no table of its own: it is one claim of the run,
whose number is the run's `ready_generation` and whose lease is the open `run_attempts` row. The design proofs are
the models in `specs/` (`workflowcall`, `groupcommit`, `workflowversion` and the models of the step tools), and the
wire is protocol 1.0 in `protocol/workflow/v1`.

## Interface

Registration and trigger:

- `New(Config)` returns a `Service`. `Config.Store` and `Config.CheckURL` are required: `CheckURL` is the SSRF
  guard of the server, and every endpoint address passes it before anything is stored.
- `Register(ctx, scope, req)` stores the workflows of one code version at one endpoint, all of them or none. A new
  code version adds a version row and becomes current; the same version again is a no-op, and the same version
  with another definition is `CodeCodeVersionConflict`. An old version becomes current again only with
  `Activate`. A new endpoint with no secret gets one, returned once in `RegisterReply.SigningSecret`. Changing the
  address or the secret of an endpoint or workflow that exists needs `MayChangeTargets`, which the API sets from
  the secrets:write permission. A workflow may name its `VersionGone` policy (`move_on` or `hold`); one that names
  none keeps the workflow's. The policy is a setting of the workflow, not part of the definition or its hash, so
  changing it under a known code version is no conflict. Each reply entry names the policy after the registration.
  A workflow this would create needs a slug that passes `domain.CheckSlug`; one that is stored under an older slug
  goes on registering.
- `CheckSyncURL(ctx, field, url)` and `Describe(ctx, url, secret)` are the two halves of a sync. `CheckSyncURL`
  refuses an address that is not http(s), is over 2048 bytes or holds credentials (`CodeBadRequest`), or that the
  guard refuses (`CodeSSRFBlocked`). `Describe` makes the signed describe call of the protocol with a fresh `dsc_` run
  id through `Config.DescribeClient` (default: the guarded client of `internal/dispatch`, with
  `Config.AllowPrivateEndpoints`), waits at most `DescribeTimeout` and reads at most `MaxDescribeAnswerBytes`. It
  returns the checked `Description`, or `CodeEndpointUnreachable` or `CodeDescribeSignatureInvalid` (502), or
  `CodeDescribeInvalid` (422) for an answer of another protocol, a bad code version, more workflows or jobs than a
  registration takes, or a schedule that is not valid or lacks the mark `domain.CodeSchedulePrefix`. The settings of a
  job (`JobSettings`) are only read: the caller checks them as the job routes do. The answer is not signed: the
  caller trusts it as it trusts the address. A `RegisterReply` entry reports `Changed` when a known code version
  was made current again or moved, which a sync calls updated.
- `Get(ctx, scope, workflowID, slug)` returns one workflow with its settings and current version, by id or slug as
  a trigger names it, or `CodeNotFound`. It carries no secret.
- `Trigger(ctx, scope, req)` creates a queued run of the current version, by workflow id or slug. A repeated
  idempotency key within 24 hours returns the first run with fresh false. The payload is checked against the input
  schema of the version. `TriggerRequest.Admit` holds the project's limits first in the transaction that creates
  the run; the API sets it so a workflow run counts against the run quotas as a job run does.

Each returns an `*Error` with a code, an HTTP status and the field at fault. `CodeConflict` is a disabled or archived
workflow.

Controls:

- `NewRunKind(RunKindConfig) (*RunKind, error)`: how `runs.Controls` cancels, pauses, resumes and replays workflow
  runs. A cancel first locks every run it may move (`TreeCanceler`), in whatever project, and releases the jobs that
  wait for the canceled ones once it has committed (`DependentReleaser`). A replay starts from the beginning with the
  input, tags and priority of the run, under the run quotas, and names who asked for it (`Replays.ReplayFor` for a
  dead letter). A cleanup run is not replayed (`runs.ErrNotSupportedByKind`): it would repeat the cleanups of its
  parent.

The call:

- `NewEngine(db, EngineConfig) (*Engine, error)` and `Engine.RunCall(ctx, runID, claim)`: make one call over HTTP
  of a run the caller claimed, and end it. A run whose claim moved on is left alone.
- `Engine.End(ctx, scope, run, CallEnd)`: end a call from its outcome, refusal or failure under the lock of the
  run. A worker's outcome ends its call with it (`FinishWorkerCall`), as the gateway stores it from the
  workflow outcome of the worker's result.
- `NewSaver(db) *Saver`, `Saver.Save(ctx, Caller, *SaveRequest)` and `Saver.ReadSteps`: the save and the journal
  read of a call. `Saver.SaveStreamSteps` is the same save for a `StepSave` on a worker stream.
  `Saver.ReadParentSteps` (a `ParentStepReader`) answers `GET .../steps?of=parent`: the next pages of the parent's
  journal for the call of a cleanup run.
- `ReadJournalPage(ctx, JournalReader, scope, runID, after)`: one page of the journal of a run for a reader that is not
  a call, in the wire form of `ReadSteps`. `internal/rest` serves it to an API key; the scope is the fence.
- `NewStepRoutes(StepStore, tokenKey) *StepRoutes`: the HTTP handlers `Save` and `Read` of `POST` and
  `GET /v2/sdk/runs/{run_id}/steps`, which `rest` mounts (`Server.SetWorkflowStepRoutes`). They check the protocol
  header, read the caller from the bearer run token and refuse a token of another run.
- `SignCallToken`, `ParseCallToken` and `CallToken.Caller()`: the run token of a call. It is a run token as every
  SDK route reads it, with the project, environment and step limit of the run, a flag for the call of a
  cleanup run, and the span of the call.
- `LimitsCache`, over a `RunLimitsReader`: the steps of a run and the branches of a group that a project allows.
  Every call carries them, the token of the call holds the step limit, and `Saver.SetLimits` gives them to the saves.
## Hides

The order of the locks, how a registration finds what it already stored, the encryption of signing secrets, the
trigger key of a run, the journal statement and its group commit, the step key, the retry of a failed step, how
an outcome maps to a move of the run, and the count of calls that failed without saving a step.

## Seams

- `Config.CheckURL`: `httputil` in the server, a function that allows all in the tests.
- `Config.RunCreated`: called in the transaction of a new run. The server sends the ready event of the run there
  (`queue.AnnounceWorkflowRunInTx`).
- `RunLimitsReader` reads the limits of a project. `StoreRunLimits` reads them from its settings. `BranchCounter` is the
  count of a group's branches, which the store of a saver with limits must have and `*store.Queries` has.
- `CallStore` and `SaveStore` are the store methods the engine and the saver use. `*store.Queries` meets both.
- `EngineConfig.Client` replaces the SSRF-guarded client of `dispatch` in tests. A client without a transport of
  its own is refused.

## Edges

Imports `dispatch` (the guarded HTTP client), `dispatch/workertask`, `store`, `domain`, `crypto`, `groupcommit`, `runs`,
`crashpoint`, `telemetry` and the worker protocol types. Imported by `cmd/strait` (wiring) and `internal/rest`, and through interfaces of their own by `worker`
(`WorkflowCaller`) and `workers` (`StepSaver`). `internal/workers` registers the workflows a worker serves through
the store directly, with the same definition checks from `internal/domain`.

## Data

- `workflows`, `workflow_endpoints` and `workflow_versions` through `store`, plus
  `runs`, `trigger_keys`, `event_outbox` and `timers` for a run.
- `workflow_run_steps`: one row per step of a run, keyed by `(run_id, step_key)`,
  partitioned by run id. Results are `json`, not `jsonb`, so a call gets the bytes the first save sent.
- `run_attempts.saved_steps`, `pause_requested` and `waits_resolved`: what the next save of a call learns, and
  whether a claim made progress.

## How it works

1. Register checks the protocol, the request and each definition, then asks the guard about the address, then
   stores it all in one transaction of the store.
2. Trigger checks the request, then the store locks the workflow and its current version, checks the input, claims
   the idempotency key, and inserts the run with its run.created event, its deadline timer and its ready event
   (`queue.AnnounceWorkflowRunInTx`).
3. The claim of the HTTP runs takes the ready event with its kind, and the executor calls `RunCall`. The engine
   reads the run and the first megabyte of its journal, signs the body with the endpoint secret (and the previous
   one during a rotation), and POSTs it with a run token valid for the timeout plus a minute.
4. The code saves steps with that token. A save is checked, then joins a group: one statement locks the open
   attempt rows in run id order, checks the claim, project, environment and, on a stream, the worker task, checks
   `met` and the step limit, renews the lease, and writes the rows. The first save of a step wins; only the next
   try of a `running` step changes a row. Each save gets the rows as they are.
5. The answer of the call is an outcome or a refusal. `EndWorkflowCall` locks the run, and the decider picks the
   move from the outcome and the state under the lock (rules 3 to 5 of `specs/workflowcall`).

### Calls that fail

Only an empty call, one that failed and saved no step, counts toward the limit and raises the attempt. A call that
saved goes on with the same attempt, and the count starts again (`EmptyCalls`).

- A version with no retry policy gets `domain.DefaultWorkflowAttempts` (3) empty calls in a row, with exponential
  delays. While the app cannot be reached it gets `domain.DefaultWorkflowUnreachedAttempts` (10): the last one is about
  8.5 minutes after the first, so a restart or a deploy of the app that takes less ends no run. A policy of the
  customer is always kept as it is.
- "Cannot be reached" is `CallEnd.NotReached`: no connection, a name that does not resolve, a broken connection, or a
  502 or 503 of a proxy with no app behind it (`proxyFoundNoApp`). A 500, a 504 and a call that timed out after it
  connected are not.
- A run past the limit ends `dead_letter`, and so does one whose code ends it with an error. A typed error of the
  customer with `retry` false ends it `failed` with `non_retryable` instead (`endFailed`).

## Invariants and gotchas

- Only the first result of a select counts. The batch that decides a select gives its other waits no event
  (`eventPairing.decided`): the result would be dropped, and the event with it, while another wait of the run needs it.
- The cancel of the children of closed invokes reads each child under its lock (`LockWorkflowChildrenToCancel`) and
  moves it from that state. The timer fires once, so a move that is refused fails the batch and keeps the timer.
- The server counts the branches of an all and a race, at every depth, and the waits of a select. The count is a read
  before the save, so saves sent at the same moment can bring a group over the limit by the steps in flight; the next
  save in it is refused. The step limit is judged in the save and has no such room.
- The most a project may set is 10,000 steps and 1,000 branches. A save reads the journal's count, so a step costs more
  in a long run: about 1 ms for one of the first 1,000 and 4 ms for one of the last 1,000 of 10,000.
- A project's limits are read again after 10 seconds. Limits read before stay in use while the settings cannot be read;
  for a project never read, the call or the save fails and is tried again.
- The timer of an invoke starts a child only under the run limits of a trigger (`WaitTimers.AdmitChildren`): the
  batch takes the admission lock of the invokes' projects before it locks any run. At a limit the timer fires again
  1 s doubling to 60 s, and the step fails with `strait.quota_exceeded` only once the invoke's timeout passed.
- A child counts once on the runs meter, in the transaction that inserts it (`WaitTimers.CountChildren`). The children
  of one project in a batch are one admission, and projects go in id order (`specs/usage-admit-order`). Past
  `runs_per_day` or `runs_per_month` the children that do not fit are rolled back and their steps fail at once with
  `strait.quota_exceeded`: a wait there could last weeks (`specs/admission/AdmissionPeriod.cfg`).
- The inline input of an invoke of a workflow is checked against the input schema of the version the child will
  run, in the save's transaction (`store.WorkflowWaitOpening.CheckInput`): a refusal answers `bad_request` at
  `wait.input` and writes nothing. An `input_ref` is read before the transaction (`Saver.SetValueLoader`), its
  bytes checked against the reference's size and sha256, and held to the schema the same way; a value the run does
  not have answers `value_missing` at `wait.input_ref`. One save reads at most 32 MiB of referenced inputs.
- A call that went out is charged once, in the transaction that ends it (`callCharge`); `RefuseCall` and
  `DeferCall` end a claim its admission stopped, with no call and no charge.
- The end of a call is written again for about two minutes while the database is away (`Engine.writeEnd`): until it
  commits, the outcome is only in this process. A repeat after a commit finds the claim gone, charges nothing and
  moves nothing (`specs/workflowcall`, CompleteAnswerLost).
- An output that a `jsonb` column cannot hold (`domain.CheckStorableJSON`) ends the run `failed` at once with the
  reason, as another call would give the same output. An end that the database refuses for another value ends the
  same way, and its call is still charged (`specs/workflowcall`, OutcomeKept).
- A run keeps its version: a new code version changes only the runs triggered after it.
- A refused registration or trigger writes nothing: no run, no outbox row, no key.
- A project the scope does not reach answers not found, never forbidden.
- An expired run keeps its idempotency key past the window, as a job run does.
- A save is taken only from the claim that made the call, with the token of that run, inside its project and
  environment. The statement is the fence: the token only names who asks.
- The call of a cleanup run saves only steps of type `cleanup`, and only such a call saves one: the flag is in the
  signed token, over HTTP and on workers, so a replay of the parent that runs on past its journal starts no step of
  the parent (`specs/workflowcleanup`, NoNewStep). A save on a worker stream has no token and takes the flag of its
  run, read once for each run (`Saver.saveStream`). Only that token reads the parent's journal, found from its own run.
- A save on a worker stream is written as the JSON of the HTTP route (`saveRequestOf`), waits included, so both go
  through the same checks. A protobuf map keeps no order, so the branches of a select saved on a stream are ordered by
  label, and that order decides between two waits met at once. Over HTTP the order the client wrote decides.
- A failed cleanup gets its next try by the policy of the workflow, like a step of type `run`, and the cleanups after
  it wait. A try that would start only after the deadline of the cleanup run is not made, and the cleanup is saved as
  `failed` at once, so the others still run (`specs/workflowcleanup`, rule 6).
- A cleanup run that ends `failed`, `dead_letter` or `timed_out` left a cleanup undone. The transaction that ends it, of
  the call, of the lease sweep or of the deadline timer, writes the event `cleanup.failed` and a Record entry
  (`store.Queries.PublishCleanupsFailed`; `specs/workflowcleanup`, FailureIsTold). A cancel by a person writes neither. The
  error type `strait.cleanup_failed` counts only from a cleanup run; from any other run it is an ordinary error.
- A call is a `workflow.call` span. The work of each step it saves is a `workflow.step` span under it, recorded by
  the save that wrote the row and not by one sent again. A result the call gets back is a span with `replay=true`
  that links to the first: the id of that one comes from the run, the step and the try, so nothing is stored for
  it. A call records at most 100 replays. A step name is the customer's text, so a span has only the step key.
- A move of a run to waiting or paused gives its open attempt the new claim number, so a late save of the old call
  is refused (`run_sql.go`, `run_attempt_close`). Ending the run closes the attempt in the same statement.
- A refusal of one save is an answer of that save, never an error of the statement, so one bad save does not fail
  the group (`specs/groupcommit`, rule 1). If the group's statement fails, each caller saves alone.
- A worker-mode call that no connected worker takes is the version-gone rule of the protocol when no live worker
  of the run's code version has been seen for a minute (`versionGoneAfter`) and a live worker serves another
  version of the workflow for as long: the run moves to that version (the current one first), or is paused with
  its alert under `hold`. Otherwise it stays queued and is retried after 1 s, doubling to 60 s on the attempt's
  `versions_gone`, never in a busy loop. The count is per attempt, as on the HTTP path.
- A fresh row comes back without its result: the client has what it sent.
- Journal pages are in step key order, which is what their cursor is.
- A result over the inline limit of the call (256 KiB) is uploaded by the client and saved as `result_ref`. Such a
  save goes alone, not in the group, through `store.SaveWorkflowStepsTakingValues`, which makes the run the owner of
  the value in the transaction that writes the row (`specs/bigvalue`, Take). A value the run did not upload and does
  not own, of another project, or with another size or hash saves nothing and is refused `value_missing`; a
  reference over 10 MiB is refused `too_large`. A replay gets the reference in its journal and the client reads the
  value through the value routes.
- An input over the inline limit goes to object storage. A trigger with one is read, checked
  (`PrepareLargeTrigger`: the workflow, its state, the input schema, then the idempotency key) and its input uploaded
  as a value of the run it is about to create, before the request begins its transaction
  (`serveLargeWorkflowTrigger` in `internal/rest`). A repeat whose key already answers with a run returns that run and uploads
  nothing, as a job trigger does; a repeat that loses the key to a concurrent trigger after its upload leaves the
  value without an owner, and the sweep deletes it. The transaction of the trigger makes the run the owner
  (`store.attachWorkflowPayload`). The call carries `input_ref`, which the client reads from the value routes. The
  input of an invoke may be an `input_ref` the parent uploaded: the opening makes the parent the owner, all or none,
  before the wait is written (`value_missing` otherwise), and the start of the child makes the child an owner too, so
  the value stays however late the child starts (`specs/bigvalue`, invariant InvokeInputHasItsObject). A cleanup run
  owns the input of its parent as well. Over 10 MiB, or over 256 KiB on a server without object storage, the trigger answers `too_large`.
- A run without an idempotency key is called with its public id as its key, the same in every call; its cleanup run
  takes the same key.

## Testing

Unit tests use a store with no database, and check the signed call against
`protocol/workflow/v1/testdata/vectors/signatures.json`. Integration tests (tag integration) start a database per test;
those of the save statement are in `internal/store` and those of the ready event and the claim in `internal/queue`. The
scenario ID prefix is `WFL`. Each records its runs with `internal/testutil/tracelog/wftrace` and checks them with
`everystate conform` (against `specs/workflowcall`, and a deploy under a run against `specs/workflowversion`),
which runs when everystate is installed.

## Changing it

A change to a request or answer changes the route in `internal/rest`, its OpenAPI, the protocol schemas, and this
README. A change of a field, a key or a signature is a new protocol version (`protocol/workflow/v1/README.md`). A
change of how a call ends is a change of `specs/workflowcall`: run `make specs`. A new import needs
`internal/depguardcheck`.
