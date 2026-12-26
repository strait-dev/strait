# Architecture

The map of the Go server in `apps/strait`. Read it before your first change: it shows the parts, how a request
and a run move through them, and which document covers each topic. Words come from the
[glossary](GLOSSARY.md).

Strait is one binary. PostgreSQL 19 is the source of truth for run state, ownership, retries,
pipelines, saved workflow steps and workers. A vendored and modified PgQue snapshot inside it is the ready-event log.
Redis carries pub/sub, server-sent events, rate limits and the cache bus. Strait never runs
customer code: it calls a customer HTTP endpoint, or streams the run to a customer worker over
gRPC.

## Module map

Modules are packages under `apps/strait/internal/`, and each has a `README.md`. One line per
package is in the [package list](apps/strait/docs/architecture/overview.md#packages), and which
module may import which is under
[imports between packages](apps/strait/docs/architecture/overview.md#imports-between-packages).

```mermaid
flowchart LR
    client([Client, SDK, dashboard]) --> api[api]
    cworker([Customer worker]) <-->|gRPC| grpc[workers]

    api --> runs
    api --> pipelines
    api --> workflows
    sched[scheduler] --> runs
    pipelines --> queue
    runs --> queue
    queue --> pg[(PostgreSQL)]
    api --> store
    store --> pg

    executor[worker] -->|claim| queue
    executor --> dispatch
    executor --> pipelines
    executor --> workflows
    workflows --> dispatch
    dispatch -->|signed POST| endpoint([Customer HTTP endpoint])
    dispatch --> grpc

    pg -->|outbox| events
    events --> redis[(Redis)]
    events --> sinks[webhook, notification, logdrain, clickhouse]
```

| Part | Packages | Read |
|---|---|---|
| Entry: authentication, tenant scope, REST, the worker plane | `rest`, `access`, `projects` | [rest](apps/strait/internal/rest/README.md), [security](apps/strait/docs/architecture/security.md) |
| Run path: create, queue, claim, call, finish | `runs`, `queue`, `worker`, `dispatch` | [run lifecycle](apps/strait/docs/architecture/run-lifecycle.md) |
| Pipelines and time | `pipelines`, `scheduler` | [pipelines](apps/strait/internal/pipelines/README.md), [scheduler](apps/strait/internal/scheduler/README.md) |
| Code-first workflows, approvals | `workflows`, `approvals` | [workflows](apps/strait/docs/architecture/workflows.md), [approvals](apps/strait/internal/approvals/README.md) |
| State | `domain`, `store`, `events`, `record` | [data and tenancy](apps/strait/docs/architecture/data-and-tenancy.md) |
| Limits | `usage`, `ratelimit` | [usage and limits](apps/strait/docs/architecture/usage-and-limits.md) |

## A request

```mermaid
flowchart TD
    auth[Authenticate: API key, internal secret, run token, session or OIDC] --> gate
    gate[Gate: rate limit, permission, project state] --> admit
    admit[Admit, then open a transaction scoped to the project] --> handler
    handler[Typed handler: store and the owning module] --> commit{Status below 400}
    commit -->|yes| ok[Commit, then reply]
    commit -->|no| rollback[Roll back, then reply]
```

The reply leaves only after the commit or the rollback, so a client never sees a success that was
not stored. Streams skip this transaction and filter by project themselves. The
[rest README](apps/strait/internal/rest/README.md#how-it-works) has each step.

## A run

```mermaid
sequenceDiagram
    participant C as Caller
    participant A as api or scheduler
    participant P as PostgreSQL
    participant E as Executor
    participant T as Endpoint or worker
    C->>A: trigger, schedule or event
    A->>P: run row and ready event, one transaction
    A-->>E: wake notification
    E->>P: claim, run is running under a new claim generation
    E->>T: signed call or task
    T-->>E: result
    E->>P: move the run, fenced on the claim generation
    P-->>C: the relay publishes the change to SSE and webhooks
```

A run moves only along the table in `internal/domain`. The scheduler recovers what this path can
drop: a stale claim, a lost ready event, an expired run. The full path, with the file that does
each step, is in
[from trigger to run to dispatch](apps/strait/docs/architecture/overview.md#from-trigger-to-run-to-dispatch).

## Modes and the one build

`--mode` (or `MODE`) picks what a process runs: `api`, `engine`, `gateway`, or `all`. The
[modes table](apps/strait/docs/architecture/overview.md#modes) lists what each starts.

Every run is claimed and owned by an `engine` or `all` process. Worker streams live in the memory of the
process that accepted them, so an engine sends a worker-mode run through a database row to the `gateway`
its worker is connected to ([the contract](apps/strait/internal/workers/README.md#sending-a-task-to-another-process)).
The workers connected to an `all` process get their runs from that process only.

There is one edition and one build, `go build`, with no build tags in the product. Meters and
per-project limits come from config; pricing is outside this repository
([one build](apps/strait/docs/architecture/overview.md#one-build)).

## Beside the server

| Path | Holds |
|---|---|
| `apps/app/` | The web dashboard |
| `apps/docs/` | The user docs |
| `apps/strait/specs/` | TLA+ models of the concurrent parts ([specs](apps/strait/specs/README.md)) |
| `apps/strait/internal/crash/` | The harness that kills real processes ([crash](apps/strait/internal/crash/README.md)) |
