# Glossary

The words for things that exist in the code today. Use them in type, error, route, table, and
doc names. A word joins this file in the same pull request as the code it names. Each entry
gives the meaning, the words to avoid, and, where today's code uses another name, the name to
look for.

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
_In code today_: an `org_id` column on projects and billing tables; there is no organization
table.

**Project**:
The space inside an organization that owns agents, jobs, workflows, pipelines, runs, and keys.
_Avoid_: Workspace, account, tenant
_In code today_: `domain.Project`, table `projects`.

**Environment**:
A separate copy of a project's setup, such as development, staging, or production.
_Avoid_: Stage, deployment
_In code today_: `domain.Environment`, table `environments`.

## Work

**Worker**:
A long-running customer process that connects to Strait and runs jobs, workflow steps, and
typed tools.
_Avoid_: Agent (for the process), runner, executor, Cloudflare Worker (that is a host for an
HTTP endpoint), gateway (that is Strait's side)
_In code today_: `domain.Worker`, connected over gRPC (`internal/api/grpc`). The Go package
`internal/worker` and the `worker` mode are Strait's own executor, not a customer worker.

**HTTP endpoint**:
A customer URL that Strait calls to run a job, a workflow step, or a guard callback. On
serverless hosts such as Vercel or Cloudflare Workers, it is the SDK's serve handler.
_Avoid_: Function, webhook (a webhook is Strait telling the customer about an event)
_In code today_: `Job.EndpointURL`, execution mode `http`.

**Schedule**:
A repeating time rule that starts runs, such as every weekday at 9.
_Avoid_: Cron (in product text), timer
_In code today_: the `cron` fields on a job, run by `internal/scheduler/cron.go`.

**Job**:
A named piece of customer code that Strait calls, through an HTTP endpoint or a connected
worker. A job can run alone, on a schedule, in a pipeline, or behind a tool.
_Avoid_: Task, function
_In code today_: `domain.Job`, table `jobs`.

**Pipeline**:
A fixed graph of steps, built in the console or as config, that Strait runs in order, with
branches, waits, and approvals.
_Avoid_: Workflow (that is code-first), DAG, flow
_In code today_: named workflow everywhere: package `internal/workflow`, `domain.Workflow`,
tables `workflows` and `workflow_*`, routes under `/v1/workflows`. A "workflow" in today's code
is a pipeline.

**Step**:
One node in a pipeline, or one `step.*` call in a workflow. Strait saves each step's result.
_Avoid_: Using "step" for anything inside an agent run
_In code today_: pipeline steps only (`domain.WorkflowStep`, `domain.WorkflowStepRun`).

**Run**:
One execution of a job, a workflow, a pipeline, or an agent, from start to finish.
_Avoid_: Execution, job run, workflow run, agent run (as separate words)
_In code today_: job runs (`domain.JobRun`, table `job_runs`) and pipeline runs
(`domain.WorkflowRun`, table `workflow_runs`) are separate types with separate status sets.

**Attempt**:
One try at running a run or an action. A retry makes a new attempt.
_Avoid_: Try, execution
_In code today_: the `attempt` counter on a job run.

**Dead letter**:
A run that failed every attempt, or ended for a cause retries cannot fix, kept aside for a
person to review and replay.
_Avoid_: DLQ, poison message
_In code today_: run status `dead_letter`; replay creates a new linked run.

**Undo**:
The steps a pipeline runs to reverse steps that already finished, after a later step fails.
_Avoid_: Compensation, saga, rollback
_In code today_: named compensation (`domain.CompensationRun`, `internal/workflow`
compensation files).

**Audit event**:
One entry in the tamper-proof record of what happened.
_Avoid_: Log entry, history item
_In code today_: `domain.AuditEvent`, hash-chained per project in `internal/store`.

## Engine

**Mode**:
Which part of the one Strait binary a process runs, picked with `--mode` or `MODE`.
_Avoid_: Service (for the same binary), edition
_In code today_: `api` (REST API and the gRPC worker plane), `worker` (executor, scheduler
loops, notification and log drain workers), and `all` (both). See
[architecture/overview.md](architecture/overview.md#modes).

**Gateway**:
The Strait process whose gRPC server holds connected workers' streams and sends them runs.
_Avoid_: Worker (that is the customer's process), broker
_In code today_: an `all` process with `GRPC_ENABLED=true`. The registry of streams is in
process memory, so only the executor in the same process dispatches worker-mode runs to them
(`internal/api/grpc`).

**Ready event**:
The PgQue event that makes a queued run claimable. A run that is queued without one waits
until the ready-run reconciler sends it again.
_Avoid_: Queue message, job message
_In code today_: sent by `internal/queue` (`pgque_ready.go`) with a marker row in
`strait_pgque_ready_events`; the reconciler is `internal/scheduler/ready_run_reconciler.go`.

**Drain**:
What a process does on SIGTERM: it stops taking new work and waits for work in flight,
up to a timeout, before it exits.
_Avoid_: Graceful kill, shutdown (for the waiting part)
_In code today_: `WORKER_DRAIN_TIMEOUT` and the executor drain in `internal/worker`.

**Timer**:
A stored due time after which the engine wakes a run: a delayed run's `scheduled_at`, or a
failed attempt's retry. Timers are rows, not in-memory state, so they survive restarts.
_Avoid_: Cron (that is a schedule), sleep (for the stored row)
_In code today_: delayed runs are promoted by the delayed poller (`scheduler.DelayedPoller`,
every worker runs one) against the database's `NOW()`; retries are `job_retries` rows whose
`next_retry_at` the failing engine process stamps from its own clock.

**Claim lease**:
How long a claimed run may go without a heartbeat before another engine process takes it
over.
_Avoid_: Lock, timeout (that is the call's limit)
_In code today_: `STALE_THRESHOLD`; the reaper requeues an `executing` run whose last
heartbeat (stamped with the database's `NOW()`) is older than it.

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
A proxy the crash harness puts in front of its fake endpoint to see each call while it is
in flight, so a test can kill or pause a process in the middle of a call.
_Avoid_: Interceptor, sniffer
_In code today_: `crash.CallTap`, from `Stack.NewCallTap()`.

**Postgres failover**:
The loss of the Postgres primary and the switch to a replica: every connection drops, the
database is unreachable for a short outage, then it answers again with every committed
transaction kept.
_Avoid_: Database restart, DB blip
_In code today_: simulated in the crash harness by `crash.PostgresProxy.Failover`, a TCP proxy
that drops and refuses connections for the outage.

**Gate**:
A crash harness stand-in between a job and the fake HTTP endpoint that records each call as
it arrives and can hold or fail calls, so a test can kill or stall the process that made a
call while the call is in flight.
_Avoid_: Proxy (for this rig), mock endpoint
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
