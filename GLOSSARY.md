# Glossary

The words for things that exist in the code today. Use them in type, error, route, table, and
doc names. A word joins this file in the same pull request as the code it names. Each entry
gives the meaning, the words to avoid, and, where today's code uses another name, the name to
look for. How the parts fit together is in [ARCHITECTURE.md](ARCHITECTURE.md).

## Code words

These describe code structure, not the product.

**Module**:
One package under `apps/strait/internal/<name>` that owns a piece of behavior behind an
interface.
_Avoid_: Service, component, layer

**Interface**:
Everything a caller must know to use a module: its exported Go interfaces and types, its typed
errors, and the invariants, ordering, and limits the types do not say.
_Avoid_: API (that is the REST surface), contract (alone)

**Implementation**:
What a module hides behind its interface. Callers never depend on it.
_Avoid_: Internals (as a noun for the module's own code)

**Depth**:
How much behavior a module hides compared with the size of its interface. A deep module has a
small interface over a lot of implementation.
_Avoid_: Complexity, size

**Seam**:
A place where an interface lets one implementation be swapped for another without changing
callers. A seam is real only when at least two adapters fill it; with one, it is hypothetical.
_Avoid_: Hook, extension point

**Adapter**:
A type that fills a seam by satisfying its interface, such as a Postgres store or a test fake.
_Avoid_: Driver, provider (for the type), plugin

## Workspace

**Organization**:
The company that owns projects and members.
_Avoid_: Account, tenant, team
_In code today_: table `organizations`, whose `external_ref` is the id the sign-in system
gives and the API takes. `projects.org_id` points at the row.

**Project**:
The space inside an organization that owns jobs, pipelines, runs, and keys.
_Avoid_: Workspace, account, tenant
_In code today_: `domain.Project`, table `projects`.

**Environment**:
A separate copy of a project's setup, such as development, staging, or production.
_Avoid_: Stage, deployment
_In code today_: `domain.Environment`, table `environments`.

**Bundle**:
One document with the configuration of a project: environments, job groups, jobs, pipelines, webhook
subscriptions and schedules. It is checked against a project, and then applied all or nothing.
_Avoid_: Manifest, template, config file, debug bundle (that is the record of one run)
_In code today_: `bundle.Bundle` (`internal/bundle`), routes `/v2/bundles/check` and `/v2/bundles/apply`.

## Work

**Worker**:
A long-running customer process that connects to Strait and runs jobs.
_Avoid_: Agent (for the process), runner, executor, Cloudflare Worker (that is a host for an
HTTP endpoint), gateway (that is Strait's side)
_In code today_: `domain.Worker`, connected over gRPC (`internal/workers`). The Go package
`internal/worker` is Strait's own executor, not a customer worker.

**HTTP endpoint**:
A customer URL that Strait calls to run a job. On
serverless hosts such as Vercel or Cloudflare Workers, it is the SDK's serve handler.
_Avoid_: Function, webhook (a webhook is Strait telling the customer about an event)
_In code today_: `Job.EndpointURL`, dispatch mode `http`.

**Schedule**:
A repeating time rule that starts runs, such as every weekday at 9.
_Avoid_: Cron (in product text), timer
A job, pipeline or workflow can have several, each with a name, a payload and a pause of its own.
The customer's code can declare one: its name starts with `code:`, and each deploy sets it to what the code says.
_In code today_: `domain.Schedule`, table `schedules`, fired by the schedule leader
(`internal/scheduler/cron_leader.go`). The `cron` fields on a job or pipeline keep one default schedule with
the id of their target.

**Job**:
A named piece of customer code that Strait calls, through an HTTP endpoint or a connected
worker. A job can run alone, on a schedule, or in a pipeline.
_Avoid_: Task, function
_In code today_: `domain.Job`, table `jobs`.

**Workflow**:
A customer's durable function, written as `step.*` calls in their own code. Strait saves each step's result, so
the workflow survives crashes and waits.
_Avoid_: Function, flow, pipeline (that is a fixed graph)
_In code today_: package `internal/workflows`, tables `workflows`, `workflow_versions` and `workflow_endpoints`, routes
under `/v2/workflows`.

**Pipeline**:
A fixed graph of steps, built in the console or as config, that Strait runs in order, with
branches, waits, and approvals.
_Avoid_: Workflow (that is code-first), DAG, flow
_In code today_: package `internal/pipelines`, `domain.Pipeline`, tables `pipelines` and
`pipeline_*`, routes under `/v2/pipelines`.

**Step**:
One node in a pipeline, or one named piece of work in a workflow. Strait saves each step's result.
_Avoid_: Using "step" for anything inside an agent run
_In code today_: pipeline steps are `domain.PipelineStep` and `domain.PipelineStepRun`; workflow steps are rows of
`workflow_run_steps`.

**Run**:
One execution of a job, a pipeline or a workflow, from start to finish.
_Avoid_: Execution, job run, workflow run, agent run (as separate words)
_In code today_: job runs (`domain.JobRun`, table `runs`) and pipeline runs
(`domain.PipelineRun`, rows of `runs` with kind `pipeline`) are separate types with
separate status sets. A workflow run is a row of `runs` with kind `workflow`.

**Attempt**:
One try at running a run or an action. A retry makes a new attempt.
_Avoid_: Try, execution
_In code today_: the `attempt` counter on a job run, with one `run_attempts` row per attempt.

**Dead letter**:
A run that failed every attempt, or ended for a cause retries cannot fix, kept aside for a
person to review and replay. A pipeline event that failed every retry is one too.
_Avoid_: DLQ, poison message
_In code today_: run status `dead_letter`, whose replay creates a new linked run; and the
`pipeline_dead_letters` table, whose replay tries the event again.

**Hidden run**:
A dead letter that the caps or the age limit of the dead letter queue took out of sight. Every read answers
as if it did not exist, except the dead letter lists and an unhide, for a caller with `dead-letters:replay`.
_Avoid_: Masked run, archived run
_In code today_: `visible_until` on the run, set when the run is hidden and cleared by an unhide.

**Undo**:
The jobs a pipeline run starts after it failed, timed out or was canceled, to reverse the work of its
steps. The run keeps its status.
_Avoid_: Compensation, saga, rollback
_In code today_: `undo_state` on the pipeline run and `internal/pipelines/undo.go`. One undo step is
still a `domain.CompensationRun`, and the steps of a stored pipeline version still say
`compensation_job_id`. The API, bundles and the input of an undo job say `undo_job_id` and
`undo_timeout_secs`.

**Approval**:
A person's yes or no on one pipeline step or held action that waits for it. The run waits until
an approver answers, the approval expires, or the run ends.
_Avoid_: Review, sign-off
_In code today_: `internal/approvals`, table `approvals`, answered through
`POST /v2/approvals/{approval_id}/decide`.

**Approval route**:
Who decides the approvals of one tool, one risk tier or one tag, and how long they have.
_Avoid_: Approval policy, approval rule
_In code today_: `approvals.Route`, table `approval_routes`, `/v2/approval-routes`.

**Approver**:
A person allowed to answer an approval, named on the step.
_Avoid_: Reviewer, signer
_In code today_: the `approvers` of the approval, from the step's `approval_approvers` or from a route.

**Audit event**:
One entry in the Record: who did what to which thing, and when.
_Avoid_: Log entry, history item
_In code today_: `domain.AuditEvent`, a row of `record_entries`.

**Record**:
The tamper-evident history of one project: a single chain of audit events in which each entry
covers the one before it.
_Avoid_: Audit log, ledger
_In code today_: `internal/record`, tables `record_entries`, `record_heads`, `record_checkpoints`
and `record_legal_holds`.

## Workflow building blocks

**Code version**:
One deployed build of a customer's workflow code, named by the customer. A run is pinned to one.
_Avoid_: Release, workflow version
_In code today_: `workflow_versions.code_version`, registered by `workflows.Service.Register`.

**Sync**:
Telling Strait which code is live at an endpoint after the customer's host deployed it: Strait makes a describe call
to the endpoint and registers what it answers with, its code version, workflows and jobs, all or none. A sync makes
that code version current, so a sync of an older build rolls back. It applies the job settings and the schedules of the
code, and removes nothing but a schedule that left the code.
_Avoid_: Deploy, push, publish
_In code today_: `POST /v2/endpoints/sync`, the CLI's `strait sync`, `rest.endpointSyncAPI`.
"Deployment" names only the `/v2/deployments` routes; a sync does not use them.

**Describe call**:
The signed call of a sync that asks `serve()` what it runs. It has `X-Strait-Call: describe`, a run id of the form
`dsc_<ulid>`, and no run behind it.
_Avoid_: Introspection, discovery, manifest call
_In code today_: `workflows.Service.Describe`; `protocol/workflow/v1/README.md`, The describe call.

**Per-build URL**:
The address a host gives one build of the code, beside the stable address of the endpoint. A sync registers the code
version and its jobs there when the describe call answers with one.
_Avoid_: Preview URL, deploy URL
_In code today_: the field `url` of the describe answer, `per_build_url` of the sync answer.

**Call**:
One visit of the engine to a workflow's code. It goes through the saved steps, runs new ones, and ends with one
call outcome. A run usually needs several calls.
_Avoid_: Attempt (a call that goes on with a run is not a retry), invocation, tick
_In code today_: `workflows.Engine.RunCall`. A call has no table: it is one claim of the run.

**Call outcome**:
How a call ended: completed, failed, waiting, continue, step failed, or code changed.
_Avoid_: Run state, status
_In code today_: `workflows.Outcome`.

**Claim number**:
The number of a call. Only the call with the run's current number may save.
_Avoid_: Generation, token
_In code today_: `runs.ready_generation`; the field `claim` of the protocol.

**Step journal**:
The saved steps of one workflow run. A call goes through them before it runs anything new.
_Avoid_: Event history, activity log
_In code today_: table `workflow_run_steps`.

**Step save**:
The moment Strait accepts a step's result into the step journal. After it the step never runs again in that run.
_Avoid_: Checkpoint (that is a job's own saved progress), commit, ack
_In code today_: `workflows.Saver.Save`.

**Step key**:
The identity of a step in its run: its branch path, its name, and a counter for a name that occurs again.
_Avoid_: Step id, index
_In code today_: `workflowclient.Key`, the same bytes as `testdata/vectors/step-keys.json` of the protocol.

**Branch path**:
Where a step sits inside the parallel parts of a workflow. It is part of the step key.
_Avoid_: Thread, index

**Step attempt**:
One try at running one step. It is separate from the attempts of its run.
_Avoid_: Attempt (alone, inside a workflow)

**Wait**:
Something a run needs before it can go on: a time, an event or a child run. It resolves, expires, or is canceled,
once.
_Avoid_: Trigger, signal, block
_In code today_: table `workflow_run_waits`.

**Time budget**:
How long one call may go on starting new steps before it hands the run back.
_Avoid_: Timeout (that ends work; a time budget splits it)
_In code today_: the field `budget_ms` of the protocol.

**Patch marker**:
A named point in workflow code, written with `step.patched`, that lets new runs take new code while old runs keep
their old path.
_Avoid_: Migration, version bump

**Held version**:
A run paused because its code version is gone and its workflow asks to hold such runs.
_Avoid_: Stuck run, parked run
_In code today_: the policy `hold` (`domain.VersionGoneHold`).

**Cleanup step**:
A step registered with `step.defer` that runs when the run ends, whatever the outcome.
_Avoid_: Finalizer, undo (undo belongs to pipelines)

**Cleanup run**:
The linked run that runs the cleanup steps of a workflow run that ended.
_Avoid_: Undo run, finalizer
_In code today_: table `workflow_cleanups`, created by the database trigger `workflow_run_cleanup`. One that leaves a
cleanup undone writes the event `cleanup.failed`.

## States and ids

**Public id**:
An id as a client sees it: a short prefix naming the kind, an underscore, and a UUIDv7 in
base32, such as `run_01h455vb4pex5vsknk084sn02q`.
_Avoid_: Slug, external id
_In code today_: `domain.EncodeID` and `domain.ParseID`; the database holds the UUID.

**Run state**:
Where a run is in its life: scheduled, queued, running, waiting, paused, completed, failed,
timed_out, expired, canceled, or dead_letter.
_Avoid_: Status values outside this list, such as delayed, dequeued, or crashed
_In code today_: `domain.RunStateName`; see [run lifecycle](apps/strait/docs/architecture/run-lifecycle.md).

**Index state**:
A run's state as the indexes see it: `active` for a queued or a running run, and the run state for
every other. It exists so that starting a run writes no index; `state` still says where the run is.
_Avoid_: Using it to tell whether a run started, active state as a run state
_In code today_: the generated column `runs.index_state`; see [run
lifecycle](apps/strait/docs/architecture/run-lifecycle.md#what-an-index-costs-a-run).

**Failure reason**:
Why a run ended failed or dead_letter, or a step ended failed: job_error, system_error, crash,
non_retryable, unreachable, or code_changed.
_Avoid_: Extra states for kinds of failure, error class
_In code today_: `domain.FailureReason`, on `failed` and `dead_letter` job runs.

**Declared error**:
A failure that customer code gave a type, and said whether to retry. One that is not retried ends its
run failed; one that is follows the retry policy. The user docs call it a typed error.
_Avoid_: Expected error, business error
_In code today_: `domain.DeclaredError`, in `runs.declared_error`.

**Run deadline**:
The time a run must be over, retries and waits included. A spawned child never has a later one than
its parent.
_Avoid_: Run timeout (the setting it is computed from), start deadline (when a run must have started)
_In code today_: `runs.deadline_at`.

**Attempt deadline**:
The time one attempt of a job must have ended. The next attempt has a new one.
_Avoid_: Run deadline (that is for the whole run)

**Run kind**:
What a run executes: job, workflow, pipeline, agent, or external (an agent that runs outside
Strait).
_Avoid_: Run type
_In code today_: `domain.RunKind`.

**Step state**:
Where a workflow step is in its life: running, waiting, completed, or failed.
_Avoid_: Run states for steps
_In code today_: `domain.StepState`; pipeline steps use `domain.StepRunStatus`.

**Action state**:
Where one proposed tool call is in its life: proposed, held, approved, rejected, blocked,
running, done, or failed.
_Avoid_: Run states for actions
_In code today_: `domain.ActionState`.

**Draft mode**:
A way of handling actions in which each one is held and shown as what would have happened, and
none runs.
_Avoid_: Dry run, sandbox
_In code today_: `domain.ActionModeDraft`.

**Risk tier**:
How risky a tool is: read, write, or critical. A tool nobody has classified is unclassified,
which is not the same as read.
_Avoid_: Risk level, sensitivity
_In code today_: `domain.RiskTier`.

**Sealed value**:
A secret wrapped so that printing, logging, or encoding it shows `[sealed]`.
_Avoid_: Masked value, redacted string
_In code today_: `domain.SealedValue`.

**Large value**:
A payload or a result kept in object storage, with a reference (key, size and SHA-256) in its place.
Each event, step and run that refers to it is an **owner**, and it is deleted after its last owner.
_Avoid_: Blob, attachment, artifact
_In code today_: `domain.ValueRef` and [bigvalue](apps/strait/internal/bigvalue/README.md), where it is a big value.

**Delivery pause**:
The stop of every delivery to customers, held by an operator. What is due waits without using an attempt.
_Avoid_: Maintenance mode, kill switch
_In code today_: table `delivery_pause`, `store.DeliveriesPaused`.

**Project webhook secret**:
The secret of a project that signs the deliveries of no subscription: job webhooks and the announcements of event waits.
_Avoid_: Job webhook secret
_In code today_: table `project_webhook_secrets`, `store.RotateProjectWebhookSecret`.

**Worker signing secret**:
The secret that signs the workflow calls to the workers of one environment, or to those whose API key has no environment.
_Avoid_: Worker key, worker token
_In code today_: table `worker_signing_secrets`, `store.RotateWorkerSigningSecret`.

**URL review**:
The setting of a project under which a delivery to a new webhook URL waits until a project admin approves the URL.
_Avoid_: Allowlist, URL verification
_In code today_: tables `webhook_url_reviews` and `webhook_url_approvals`, `store.ApproveWebhookURL`.

## Engine

**Mode**:
Which part of the one Strait binary a process runs, picked with `--mode` or `MODE`.
_Avoid_: Service (for the same binary), edition
_In code today_: `api` (the HTTP API), `engine` (executor, scheduler loops, event relay and
delivery workers), `gateway` (the gRPC worker plane), and `all` (the three in one). See
[architecture overview](apps/strait/docs/architecture/overview.md#modes).

**Gateway**:
The Strait process whose gRPC server holds connected workers' streams and sends them runs.
_Avoid_: Worker (that is the customer's process), broker
_In code today_: a `gateway` process, or an `all` process with `GRPC_ENABLED=true`. The registry of streams is in
process memory. `workers.Sender` is how an engine reaches a gateway in another process (`internal/workers`).

**Ready event**:
The PgQue event that makes a queued run claimable. A run that is queued without one, or
whose marker is older than 20 seconds with no claim (its event was lost), waits until the
ready-run reconciler sends it again. The reconciler runs every 10 seconds, so a lost event
is repaired well inside the shortest default start deadline (job timeout plus 60 seconds).
_Avoid_: Queue message, job message
_In code today_: sent by `internal/queue` (`pgque_ready.go`) with a marker row in
`strait_pgque_ready_events`; the reconciler is `internal/scheduler/ready_run_reconciler.go`.

**Run intake**:
The one path that turns a job and a list of run specs into stored runs: it claims their
idempotency keys, inserts the runs with their events and timers, and sends their ready events,
together or not at all, in a number of statements that does not grow with the list.
_Avoid_: Bulk insert, enqueue pipeline, ingestion
_In code today_: `runs.Triggerer.CreateBatch` over `queue.PgQueQueue.CreateRunsInTx`, with the SQL in
`internal/store/run_intake.go`. A single trigger uses the same insert with one run.

**Parked run**:
A queued run whose job had no room for it: over a concurrency limit, or paused or disabled.
It has no ready event until something makes room.
_Avoid_: Blocked run, delayed run, waiting run (`waiting` is a run state)
_In code today_: a `run_parked` row; the run's state stays `queued`.

**Drain**:
What a process does on SIGTERM: it stops taking new work and waits for work in flight,
up to a timeout, before it exits.
_Avoid_: Graceful kill, shutdown (for the waiting part)
_In code today_: `WORKER_DRAIN_TIMEOUT`, the executor drain in `internal/worker`, and the drain of worker
streams in `internal/workers/drain.go`.

**Timer**:
A stored due time after which the engine wakes a run: a scheduled run's `scheduled_at`, or a
failed attempt's retry. Timers are rows, not in-memory state, so they survive restarts.
_Avoid_: Cron (that is a schedule), sleep (for the stored row)
_In code today_: scheduled runs and due retries are released by the delayed poller
(`scheduler.DelayedPoller`, one leader among the engine processes) against the database's `NOW()`; a retry is
`runs.next_retry_at`, the database's `NOW()` plus the delay. Waits and
timeouts (sleep, event wait, approval, run timeout, pipeline timeout) are rows of the `timers`
table, fired by one leader (`pipelines.TimerDriver`).

**Claim lease**:
How long a claimed run may go without a heartbeat before another engine process takes it
over.
_Avoid_: Lock, timeout (that is the call's limit)
_In code today_: `STALE_THRESHOLD`, which a claim stores as `run_attempts.lease_duration`; the
reaper requeues a `running` run whose open attempt has a heartbeat (stamped with the database's
`NOW()`) older than the threshold or than that duration.

## Secrets

**Envelope**:
A secret encrypted with its own data key, kept together with that key in wrapped form. Making
one is sealing; a column that holds one ends in `_sealed`.
_Avoid_: Sealed value (that is the printing wrapper), encrypted blob, ciphertext (one part
of an envelope)
_In code today_: `projects.Sealed`, in `secrets.value_sealed` and `connections.tokens_sealed`.

**Connection**:
An account at an outside provider that one environment may act as, with its sealed tokens.
_Avoid_: Integration, credential
_In code today_: `domain.Connection`, table `connections`.

**Data key**:
The key that encrypts exactly one value.
_Avoid_: Session key, secret key

**Key provider**:
The seam to the key store that wraps and unwraps data keys: AWS KMS or a local key derived
from the application key.
_Avoid_: Vault, key manager
_In code today_: `crypto.KeyProvider`.

**Scope** (of an envelope):
The project and environment an envelope belongs to. Only that scope opens it.
_Avoid_: Context
_In code today_: `crypto.KeyScope`, `projects.Scope`. API key scopes are a different thing.

**Debug bundle**:
Everything Strait stored about one run, in one answer, for finding out what went wrong. All of it
is read at one moment and goes through redaction, and it names the parts that do not hold everything.
_Avoid_: Bundle (alone, which is a project's configuration), dump

**Support grant**:
What lets support staff read the debug bundles of one project, and nothing else, for at most 72 hours. An
admin of the project makes it and can revoke it, and every read is in the Record.
_Avoid_: Support access, impersonation
_In code today_: `domain.SupportGrant`, table `support_grants`. Its key is a support key, not an API key.

**Hidden field**:
A field whose value leaves Strait only as a keyed hash, named by a path of object keys such as
`customer.email`. A project lists its own in the setting `hidden_fields`, for debug bundles.
_Avoid_: Masked field, redacted field

## Testing

**Crash harness**:
The test rig that runs real Strait processes against real Postgres and Redis, kills them
while runs are in flight, and checks from the database that no run was lost or repeated.
_Avoid_: Chaos test (for this rig), fuzzer
_In code today_: `internal/crash`, built and run with `-tags crash`. See its `README.md`.

**Kill point**:
A named place on the run path where a crash build may kill its own process with SIGKILL,
so the crash harness can stop a process at an exact step instead of a random moment.
_Avoid_: Failpoint, breakpoint
_In code today_: `crashpoint.Hit(name)` in `internal/crashpoint`, a no-op without
`-tags crash`, armed through `STRAIT_CRASHPOINTS`.

**Call tap**:
A server the crash harness puts in front of its fake endpoint that only watches: it records
when each call starts and ends, so a test can kill or pause a process in the middle of a call.
A gate does the same and can also hold or fail calls.
_Avoid_: Interceptor, sniffer, proxy
_In code today_: `crash.CallTap`, from `Stack.NewCallTap()`.

**Postgres failover**:
The loss of the Postgres primary and the switch to a replica: every connection drops, the
database is unreachable for a short outage, then it answers again with every committed
transaction kept.
_Avoid_: Database restart, DB blip (as names for the event; a restart is how the chaos
scenario causes it)
_In code today_: simulated three ways. The crash harness drops and refuses connections for the
outage with `crash.PostgresProxy.Failover` (a TCP proxy between the engine processes and
Postgres) or `Stack.DatabaseOutage` (`ALLOW_CONNECTIONS false` plus a backend kill). The
load test chaos scenario `database_failover` (`internal/loadtest`) SIGKILLs the only Postgres
container and starts it again, so the database recovers from its log with no replica.

**Gate**:
A crash harness stand-in between a job and the fake HTTP endpoint that records each call as
it arrives and can hold or fail calls, so a test can kill or stall the process that made a
call while the call is in flight. Calls it lets through reach the endpoint, so the endpoint's
ledger still decides effects.
_Avoid_: Mock endpoint, proxy
_In code today_: `crash.Gate` in `internal/crash/gate.go`.

**Fake worker**:
A crash harness stand-in for a customer worker that connects to a gateway over gRPC, records
each run it is given, and can hold, answer, drop its connection, or die.
_Avoid_: Mock worker, worker process (for this rig)
_In code today_: `crash.WorkerClient` in `internal/crash/grpcworker.go`.

**Clock binary**:
A crash build of the Strait binary whose wall clock a test can skew or step while the
database and the other processes keep the real one.
_Avoid_: Fake clock (that replaces time inside one test process)
_In code today_: `crash.ClockBinary`, built with `go build -overlay` over `time.Now`; the
offset comes from the file named by `STRAIT_CRASH_CLOCK_FILE` (`crash.Clock`).

**Stack**:
The set of engine processes plus the Postgres, Redis, and fake customer endpoint
a crash test runs against. The chaos suite's container version is built by
`make loadtest-chaos-stack-up`.
_Avoid_: Cluster, environment (that is a product word)
_In code today_: `crash.Stack`, from `crash.Start`.

**Engine process**:
One Strait process in `api`, `engine`, `gateway`, or `all` mode, as opposed to a customer worker. Tests
kill, pause, and restart engine processes by name.
_Avoid_: Worker (for the process), node, instance
_In code today_: `crash.Process`, started from the one `strait` binary.

**Ledger**:
The record a fake of the customer's side keeps of every call or task it receives, in the test
process so killing an engine process never touches it. The invariant check reads it to decide
what was lost or repeated.
_Avoid_: Log, audit trail (that is the audit event)
_In code today_: `Endpoint.Calls()`, the fake worker's tasks, and the load test server's
dispatch ledger (`TestServer.DispatchCount`), which counts every delivery of a run.

**Effect**:
The one result a key may have at the customer endpoint: the first successful call for the key
(every successful call when the endpoint does not deduplicate). A second effect for one key
means the run was repeated.
_Avoid_: Side effect (alone), delivery (that counts calls, not effects)
_In code today_: `crash.Endpoint.Effects()`; the `RepeatedEffects` and
`CompletedWithoutEffect` fields of the crash `Report`.

**Wake**:
The moment a stored timer makes its run claimable: a scheduled run's first move from
`scheduled` to `queued`. Lateness is the wake time minus the due time, both on the database clock.
_Avoid_: Fire (alone), trigger (that starts a run)
_In code today_: `crash.TimerWake`, read by `Stack.TimerWakes`.

**Stall**:
An engine process that is alive but makes no progress, such as one paused with SIGSTOP, so its
heartbeats stop and its claim lease can run out while its connections stay open. After it
resumes, its late writes must change nothing.
_Avoid_: Hang, freeze, crash (a crash is a dead process)
_In code today_: `Process.Pause` and `Process.Resume`, used by the stalled worker and stalled
engine process tests.

**Bar**:
A measured pass bound for a scenario, such as timer wake p99 under 2 s or takeover within the
failover bound. A test asserts the bar; a miss is recorded as a finding and gated, not hidden.
_Avoid_: SLO (that is a promise to a customer), threshold (that is a setting)
_In code today_: `checkBar`, `failoverBound`, and `recoveryBound` in `internal/crash`, and the
constants of `test/loadtest` whose names end in Bar.

**Throughput ceiling**:
The highest trigger rate one deployment sustains: every run triggered in a step starts, start
p99 stays under its bar, and errors stay under 1%. It is recorded per vCPU, so runs on
different machines compare.
_Avoid_: Max load, capacity (that is a planning figure), highest load
_In code today_: LOAD-001, `TestP0ThroughputCeiling` in `test/loadtest`, reported as
`ceiling_runs_per_sec`.

## Usage

**Usage meter**:
A counter Strait records for a project per UTC day: runs, turns, actions, compute cost, token
cost, or reported cost (what runs said they spent themselves, which is never priced). Cost
meters hold integer microusd. Strait does not price them; it exposes the meters through the
API for your own reporting.
_Avoid_: Billing, quota (limits are per-project config)
_In code today_: `usage.Meter` and the `usage_daily` table.

**Usage limit**:
A per-project cap read from config at start: a meter amount per UTC day or month, or a count
of a resource a project may hold. A project with no limit, and no instance default, has none.
_Avoid_: Quota, plan limit, entitlement
_In code today_: `usage.Limits`, set with `USAGE_LIMITS`; refused calls return `usage.ErrOverLimit`.

**Run limit**:
A project's cap on how many runs it may hold queued, or executing, at one time. It is a setting of
the project, and a project without the setting has none. A trigger that would pass it is refused; a
child run a workflow starts waits for room instead.
_Avoid_: Quota, usage limit (that is a cap from config, on a metered amount or a resource)
_In code today_: `store.RunLimits`, which holds the project's other limits too;
`runs.ErrQueuedRunLimit` and `runs.ErrExecutingRunLimit`; the columns `max_queued_runs` and
`max_running_runs` of `project_settings`. The API says quota in its error messages.

**Cost budget**:
A cap in microusd that a caller of the API sets on what an organization, a project, or a job
spends per run, per day, or per month, with what happens once it is used up: `block`, `hold`,
or `warn`. It differs from a usage limit, which comes from config.
_Avoid_: Quota, spend limit
_In code today_: `domain.CostBudget`, the `cost_budgets` table, and `usage.Budgets`.

**Budget hold**:
A run that a `hold` budget moved to `paused` until a person approves it or the budget has room
again.
_Avoid_: Suspension (that is a project state), approval (that is a pipeline step)
_In code today_: `domain.CostHold` and the `cost_holds` table.
