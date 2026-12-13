# Services

Strait is one binary. `--mode` decides which parts of it a process runs. This page says what each
mode runs, how work that must have one owner finds it, and which database connections a process
opens. Words come from the [glossary](../../../../GLOSSARY.md), and
[overview](overview.md) has the modules.

## Modes

`components` in `cmd/strait/modes.go` is the only place where a mode decides what starts. Read it
for the full list; a test spells out what each mode gets. The parts that set a mode apart:

| Part | `all` | `api` | `engine` | `gateway` |
|---|---|---|---|---|
| HTTP API and dashboard streams | yes | yes | | |
| gRPC server for customer workers | yes | | | yes |
| Executor | yes | | yes | |
| Scheduler and its singletons | yes | | yes | |
| Queue ticker, on one process at a time | yes | | yes | |
| Outbox relay | yes | | yes | |
| Webhook, notification and log drain delivery | yes | | yes | |
| Budget release, run cost sweep, usage reconcile | yes | | yes | |
| Queue health sampler and database watchdog | yes | | yes | |
| Analytics export, with ClickHouse configured | yes | yes | yes | |
| Ops listener on `OPS_PORT`: `/livez`, `/readyz`, `/metrics` | | | yes | yes |

Every mode also runs the cache bus, the pool tuners and samplers, the refills of its own enqueue
tokens, its own usage leases, and the job dependents listener.

- The default is `all`. `config.Modes` lists the names, and `--mode worker` is refused with a message
  that names `engine`.
- A `gateway` needs `GRPC_ENABLED`, and its `OPS_PORT` must differ from its `GRPC_PORT`.
- Only an `engine` or `all` process claims runs. It sends a worker-mode run to the `gateway` that holds the
  worker's stream through a task row, and the `gateway` stores the answer for it.
- `all` and `api` serve health checks and `/metrics` on the API port, so they have no ops listener.
- An `api` or `gateway` process is never a singleton's holder. Stop all of them and due work still
  happens; stop every `engine` and `all` process and it does not.

## Singletons

A singleton is a loop that runs on one process at a time. Its holder is the process that holds the
loop's session advisory lock in PostgreSQL. Every `engine` and `all` process asks for every lock, so
any of them can take over, and nothing is configured as the leader. Different processes can hold
different singletons.

`scheduler.Singletons` is the registry: name, lock id, owner module, the component that starts it,
modes, and bound. The bound is the longest a singleton goes without a holder after the process that
held it is killed while another one runs, which is how often each process asks for the lock.

| Bound | Singletons |
|---|---|
| 1 s | `outbox_relay`, `timers`, `due_runs`, `cron_leader`, `queue_ticker`, `debounce_poller`, `batch_flusher` |
| 5 s | `reaper`, `chain_relay`, `dependency_release` |
| 10 s | `late_worker_results` |
| 30 s | `pipeline_repair`, `reaper_housekeeping`, `retention_records` |
| 1 to 15 min | `priority_promoter`, `announce_project_deletes`, `retention_runs`, `sweep_keys`, `slo_evaluator`, `retention_events`, `sweep_engine`, `sweep_buffers`, `anomaly_monitor` |
| 1 h | `purge_project`, `purge_connections`, `stats_aggregator` |
| 24 h | `index_maintainer`, `partition_ensurer`, `partition_reclaimer`, `plan_drift_monitor`, `dlq_age_out` |

`partition_reclaimer` runs only with `PARTITION_RECLAIM_ENABLED`. The ready-run reconciler, the
canary evaluator and the backpressure sampler take no lock: they run on every engine, and two of
them at once do no harm.

### Failover

`FailoverTarget` is 45 s: how soon another process leads after the holder dies.

- **The process is killed.** Its sessions end, PostgreSQL frees the locks at once, and another process
  takes each one the next time it asks, which is within the bound.
- **The network goes silent.** The holder pings its session every 5 s and stops its pass within 10 s
  with `store.ErrLockSessionLost`. The session has an `idle_session_timeout` of 20 s, so the server
  frees the lock 15 to 20 s after the last ping, and then the bound applies. A singleton with a bound
  of 30 s can therefore take about 50 s in this case, past the target.
- **The bound is over the target.** `Singleton.FailsOverInTarget` is false for a loop that passes less
  often than every 45 s. Its lock is free in time, and its work waits for the next pass.
- **Two holders.** A paused process can wake up and believe it still leads. No correctness rests on the
  lock: a schedule's fire has an idempotency key, the outbox relay has a fence, and a run moves
  only from the state and generation the move read.

The schedule leader gives its lock up after each 30 s term, so schedules move between processes
in normal operation.

`strait_scheduler_singleton_gap_seconds` is how long a process has gone without seeing a holder. One
process knows only what it was told when it last asked, so the gap of the deployment is the smallest over
its processes. The alerts `StraitSingletonWithoutLeader` and `StraitSlowSingletonWithoutLeader` compare
it with the bound plus the 20 s lease.

### Where the lock sessions live

Most singletons take their lock through `store.Queries.RunWithAdvisoryLock`, on the `locks` pool. The
outbox relay, the timer leader and the due-run leader hold theirs on a session of their own
(`store.OutboxListener`, `store.TimerSession`), because the same session listens for wakes. Both kinds
follow `store.DefaultLockSessionLiveness`.
[Connection pools](data-and-tenancy.md#connection-pools) has the rules a pass must keep.

## Connections of a process

`DB_MAX_CONNS` (default 50) is the budget of one process. `store.PlanPools` splits it into one pool per
path, and `poolsOfMode` gives each mode the pools it has work for. With the default:

| Pool | `all` | `api` | `engine` | `gateway` |
|---|---|---|---|---|
| `trigger` | 18 | 27 | | |
| `api` | 5 | 12 | | |
| `dispatch` | 10 | | 27 | 35 |
| `timer` | 5 | | 9 | |
| `background` | 3 | 7 | 8 | 15 |
| `analytics` | 3 | 4 | | |
| `locks` | 6 | | 6 | |

- A path that has no pool in a mode uses the `background` pool.
- The lock sessions are an eighth of the budget, at least 4 and at most 8, and come off it first.
- The schedule leader and the queue ticker keep one of the lock sessions each, so an `engine` or `all`
  process needs at least 3.
- A budget under 16 connections is one shared pool.
- `DB_API_MAX_CONNS`, `DB_TRIGGER_MAX_CONNS`, `DB_DISPATCH_MAX_CONNS`, `DB_TIMER_MAX_CONNS`,
  `DB_BACKGROUND_MAX_CONNS`, `DB_ANALYTICS_MAX_CONNS` and `DB_LOCK_MAX_CONNS` each replace one share.
  The process then opens the sum of the pools, which can pass `DB_MAX_CONNS`.

Some connections are outside the budget. Count them when you size `max_connections`:

| Connection | Modes |
|---|---|
| 1 for the database health check, so a full pool does not fail a probe | every mode |
| 1 for the job dependents listener | every mode |
| 1 for the executor's wake listener | `all`, `engine` |
| 1 for the listener of tasks and their answers | `all`, `engine`, `gateway` |
| Up to 6 more sessions: the webhook, notification and log drain listeners, the outbox relay, the timer leader and the due-run leader | `all`, `engine` |
| 2 for the purge pool, with `DATABASE_PURGE_URL` | `all`, `engine` |

What a full pool does to its path is in
[load shedding on the request pools](data-and-tenancy.md#load-shedding-on-the-request-pools).

## Direct connections

A session advisory lock and a `LISTEN` belong to one server session. A pooler in transaction mode gives a
client another session for each transaction, so two processes behind one could lead at once. The
process therefore refuses to start (`directConnectionErrors` in `internal/config`) when:

- an `engine`, `gateway` or `all` process has `DB_PGBOUNCER_MODE`, or a database URL on port 6432 or
  6543, the ports poolers use by convention
- an `api` process has `DB_PGBOUNCER_MODE` without `DATABASE_DIRECT_URL`, or a pooler port without
  `DB_PGBOUNCER_MODE`
- `DATABASE_DIRECT_URL` is itself on a pooler port

A pooler on another port, without the setting, cannot be told from a server.

Only an `api` process may use a pooler. Its migrations and its job dependents listener still connect to
`DATABASE_DIRECT_URL`. The sessions that listen or lead take that URL in every mode when it is set, and
`DATABASE_URL` otherwise (`sessionURL` in `cmd/strait`).

## Changing it

- A new part of the server is an entry in `components`, with its modes, and a line in `modes_test.go`.
- A new loop with one owner is an entry in `scheduler.Singletons`. A test fails for a lock that is not
  there. Its bound must be true with the shipped settings, because the alerts read it.
- A new session outside the pools goes in the table above and in the
  [environment variables](../../../docs/configuration/environment-variables.mdx) page.
