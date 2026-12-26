# 10,000 workers on one gateway

`TestGatewayLoad` (LOAD-026, WRK-162) connects a fleet of workers to one gateway, holds them with
heartbeats, sends them runs at a set rate and lets them leave. This page says how to run it, how to read
it and what it measured. Its defaults are the small size, 500 workers held for a minute; the full size
below sets `LOADTEST_GATEWAY_WORKERS=10000` and `LOADTEST_GATEWAY_HOLD=10m`.

It passes. With an api, an engine and a gateway process at 5f4ec1dd6, 10,000 workers for 10 minutes at
200 runs a second:

| What | Bound | Measured |
|---|---:|---:|
| Dispatch p99, from the task row to the worker | 250 ms | 16 ms |
| Heartbeat lag p99, from the worker to the database | 5 s | 2.2 s |
| Oldest heartbeat of the fleet, past its interval | 5 s | 2.1 s |
| Workers connected, streams lost | 10,000, 0 | 10,000, 0 |
| Accepted runs completed, delivered twice | all, 0 | 119,769 of 119,769, 0 |
| Triggers refused | 1% | 0.19% |
| Queue health | the limits of [queue-health.md](queue-health.md) | none broken |

The credit check of WRK-162 is not in that run. With the check, each fleet worker counts the tasks it holds, reports its free
slots in its heartbeats and counts an assignment that reaches it with every slot taken; after the drain
no `worker_tasks` row of the job may be open. At the small size (500 workers of 8 slots, 200 runs a
second for a minute) no worker held more than 2 tasks, none was over its slots and no task was left open.
Saturated (20 workers of 2 slots, 1 s of work, 30 runs a second) the most a worker held was 2 of 2.

## Run it

It needs a machine for itself, with Docker. The command below runs the full load of LOAD-026; without the
two size settings it runs the small one. From `apps/strait`:

```bash
STRAIT_TEST_FRESH_CONTAINER=1 \
STRAIT_TEST_POSTGRES_ARGS="shared_preload_libraries=pg_stat_statements max_connections=400 fsync=on" \
LOADTEST_GATEWAY=1 LOADTEST_GATEWAY_TOPOLOGY=split LOADTEST_SERVER_LOG_LEVEL=warn \
LOADTEST_GATEWAY_WORKERS=10000 LOADTEST_GATEWAY_HOLD=10m \
LOADTEST_RESULTS_DIR=/tmp/gateway-load \
go test -count=1 -timeout 40m -tags loadtest,integration -run '^TestGatewayLoad$' -v ./test/loadtest/
```

`fsync=on` matters: test databases run without it, and then no figure has the disk in it. The result
records the setting. The results directory gets the result, the raw health series and the server logs.

| Variable | Default | What it sets |
|---|---|---|
| `LOADTEST_GATEWAY_TOPOLOGY` | `all` | `split` runs `api`, `engine` and `gateway` processes; `all` runs one |
| `LOADTEST_GATEWAY_WORKERS` | 500 | Workers, each with one stream; the full size is 10000 |
| `LOADTEST_GATEWAY_RAMP` | 60s | The time they connect over, evenly |
| `LOADTEST_GATEWAY_HOLD` | 1m | How long they stay while runs are sent; the full size is 10m |
| `LOADTEST_GATEWAY_RATE` | 200 | Runs triggered a second |
| `LOADTEST_GATEWAY_HEARTBEAT` | 10s | How often a worker sends a heartbeat |
| `LOADTEST_GATEWAY_WORK` | 0 | How long a worker takes for a run |
| `LOADTEST_GATEWAY_SLOTS` | 8 | Slots of a worker |
| `LOADTEST_GATEWAY_KEYS` | 10 | API keys the workers share |
| `LOADTEST_GATEWAY_STREAMS_PER_CONN` | 1 | Streams on one connection; a real worker has its own |
| `LOADTEST_GATEWAY_CLIENTS` | 4 | Client processes the test starts |
| `LOADTEST_STRAIT_BIN`, `LOADTEST_FLEET_BIN` | built | Prebuilt server and client |
| `LOADTEST_SERVER_<NAME>` | | Setting `<NAME>` of the server |

The test raises its own limit of open files and those of its clients, up to the hard limit: 10,000
workers need a hard limit of 21,000 (`ulimit -Hn`). It raises the stream limits of its project in
`project_settings`, because the defaults are 1,000 for a project and 100 for a key.

**Clients on other machines.** Set `LOADTEST_GATEWAY_REMOTE_CLIENTS` to their number,
`LOADTEST_GATEWAY_HOST` to the address they reach this machine at and `LOADTEST_GATEWAY_CONTROL_PORT` to
a fixed port, then start `workerfleet -control <host>:<port>` on each
(`go build -tags loadtest ./internal/loadtest/cmd/workerfleet`). The control port has no authentication
and the gateway runs without TLS, so use a private network only. The clients of 10,000 workers take 0.2
cores, so one machine is enough for this load.

## What is measured

- **Dispatch latency** is from `worker_tasks.assigned_at`, by the database's clock, to the message in the
  client. `assigned_at` is the start of the transaction, so the commit is in it. `row_to_gateway` is the
  part until the gateway claimed the row.
- **Heartbeat lag** follows 100 workers: from the client's send to the first read, every 100 ms, that
  finds it in `workers.stream_lease_expires_at`. `received` is the same until the gateway had it. The
  oldest heartbeat covers every worker, every 2 s. A gateway writes every 2 s, so about 2 s is the floor.
- **Liveness write** is the statement of `store.FlushWorkerLiveness` in `pg_stat_statements`.
- **Memory per socket** is the gateway process after the ramp, less the same process before it, over the
  workers.
- **Queue health** uses the limits of the system benchmark.

## Numbers

All on one box of 4 vCPU and 8 GB that also runs Postgres, Redis and the clients. A box of 16 vCPU was
not measured. Read them against each other, not as what a production node does.

| | `all`, d3df8b2a2 | `all`, d3df8b2a2 | split, 631d37776 | split, 5f4ec1dd6 |
|---|---:|---:|---:|---:|
| `fsync` | off | on | on | on |
| Dispatch p50 / p99 / max | 0.8 / 3 / 29 ms | 1 / 7 / 59 ms | 5 / 31 / 151 ms | 3 / 16 / 890 ms |
| Heartbeat stored p50 / p99 / max | 1.1 / 2.1 / 2.3 s | 1.1 / 2.2 / 2.4 s | 3.4 / 9.8 / 11.1 s | 1.2 / 2.2 / 2.4 s |
| Liveness write mean / max | 39 / 91 ms | 42 / 167 ms | 1,565 / 4,732 ms | 59 / 154 ms |
| Workers in one write | 3,051 | 3,056 | 4,983 | 3,068 |
| WAL of one write | 1.33 MB | 1.33 MB | 2.21 MB | 1.35 MB |
| Liveness share of all WAL | 18% | 18% | 15% | 17% |
| Memory per socket (RSS) | 123 KB | 128 KB | 124 KB | 127 KB |
| Queued to claimed p99 | 49 ms | 69 ms | 736 ms | 212 ms |
| Postgres / server / machine cores | 0.6 / 0.7 / 1.8 | 0.7 / 0.7 / 1.9 | 1.6 / 0.9 / 3.0 | 1.0 / 0.7 / 2.1 |
| Triggers refused, of 120,000 | 0 | 8 | 0 | 231 |
| Verdict | pass | fail: 8 triggers refused | fail: heartbeat lag | pass |

The first two columns are from before a gateway process delivered the runs of an engine. The topology
and the revision both differ from the others, so the difference is not the cost of the split alone. The
third column is the write that joined its batch; the fourth is the one in use.

A socket costs about 125 KB: 50 KB of it is the stacks of 9 goroutines and 60 to 80 KB is heap. The
gateway process peaked at 1.9 GB with 10,000 workers. From 1,000 to 20,000 workers a socket cost 112 to
128 KB.

### Other sizes

In `all` mode at d3df8b2a2, with `fsync` off and a hold of 1 or 2 minutes:

| Workers | Runs/s | Dispatch p99 | Heartbeat p99 | Liveness write mean | Machine cores | Refused triggers |
|---:|---:|---:|---:|---:|---:|---:|
| 200 | 50 | 1 ms | 2.0 s | 0.7 ms | 0.6 | 0 |
| 1,000 | 200 | 2 ms | 2.0 s | 3.3 ms | 1.2 | 0 |
| 2,500 | 200 | 2 ms | 2.1 s | 8.3 ms | 1.2 | 0 |
| 10,000 | 200 | 2 ms | 2.1 s | 34 ms | 1.6 | 0 |
| 20,000 | 200 | 6 ms | 2.6 s | 83 ms | 2.1 | 3 of 12,000 |
| 10,000 | 400 | 6 ms | 2.2 s | 45 ms | 2.3 | 0 |
| 10,000 | 800 | 8 ms | 2.1 s | 39 ms | 2.4 | 24,349 of 48,000 |

## What limits it

**The liveness write, fixed in 24cac5a8e.** `FlushWorkerLiveness` joined the batch to the rows it updated to
learn which workers it renewed. Postgres expected 1 row from that update and picked a nested loop, so the
cost grew with the square of the batch: 13.8 million pairs for 3,716 workers, and 4.7 s for the longest
write. Since that commit it groups the two lists instead of joining them, and a write of 3,068 workers takes 59 ms.

**The choice of a worker, fixed in 537c85063.** The engine read every live worker of the queue for each batch
of runs, and every live worker again for the queues it claims from, with a count of the open tasks of each.
With 10,000 workers on one queue that was 0.6 to 1.0 cores of Postgres. Since that commit it keeps the fleet in memory,
reads it once a second and confirms the workers it chose by key
([how](../../internal/workers/README.md#the-choice-of-a-worker)). Both revisions in `split` mode with `fsync`
on, 200 runs a second and a hold of 2 minutes, two runs each:

| | 10,000 workers, before | 10,000, after | 200 workers, before | 200, after |
|---|---:|---:|---:|---:|
| Postgres cores of the choice | 0.87, 0.99 | 0.03, 0.05 | 0.012, 0.025 | 0.003 to 0.006 |
| Reads of the workers, calls and mean | 954 of 109 ms, 835 of 143 ms | 119 of 23 ms, 113 of 42 ms | 1,676 of 0.8 ms, 1,543 of 2.0 ms | 581 of 0.7 ms, 580 of 0.6 ms |
| Confirmations, calls and mean | | 11,714 of 0.09 ms, 13,904 of 0.12 ms | | below the 25 longest statements |
| All of Postgres, cores | 1.6, 1.6 | 1.1, 1.3 | 1.0, 1.4 | 1.0, 0.9 |
| Dispatch p99 | 134, 169 ms | 23, 56 ms | 28, 89 ms | 22, 15 ms |
| Queued to claimed p99 | 28, 54 s | 0.4, 0.7 s | 0.3, 0.8 s | 0.2, 0.1 s |
| Triggers refused, of 24,000 | 329, 2,670 | 0, 6 | 0, 27 | 0, 0 |
| Verdict | fail: triggers, queue health | pass | pass | pass |

The boxes differed from each other and were slower than the one of the table above: the liveness write took 180
to 390 ms instead of 59 ms. So compare the columns of this table only, and by the sizes of the steps. In the
first pair the choice took 0.87 and 0.03 cores.

`EXPLAIN (ANALYZE, BUFFERS)` of the same statements on 10,000 workers of 8 slots and 200,000 finished tasks, with
nothing else running:

| Open tasks | Workers of a queue, before | Queues to claim from, before | The fleet, now | 60 confirmations, now |
|---|---:|---:|---:|---:|
| 176, nearly all idle | 11 ms | 18 ms | 2 ms | 0.3 ms |
| 76,000, 95% of the slots | 80 ms | 127 ms | 39 ms | 1.5 ms |
| 80,000, full | 100 ms | 126 ms | 36 ms | 1.0 ms |

A reading of a full fleet uses three processes of Postgres for a part of its time. At one reading a second it
stays below 0.1 cores for each engine.

**A connect storm, fixed in f423e84f5.** 10,000 workers that connected within 1 s were refused about 30,000
times before all were in. Each connect checked its stream limit with a Redis call of its own, the wait for
one of the 30 Redis connections of the process counted against the 500 ms of the call, and the circuit
breaker opened while Redis used 0.08 cores. Since that commit the connects that wait share one Redis call, the breaker
counts only what Redis did, and the registration writes its row and its lease in one statement. With
default settings, `LOADTEST_GATEWAY_RAMP=1s` and a hold of 25 s, `fsync` on:

| Workers | Topology | Revision | Refusals | All connected after | Connect p50 / p99 |
|---:|---|---|---:|---:|---:|
| 10,000 | split | 38d99c35a | 29,936 | 8 s | 2.5 / 2.9 s |
| 10,000 | split | f423e84f5 | 0 | 4 s | 3.0 / 3.4 s |
| 10,000 | split, again | f423e84f5 | 0 | 4 s | 2.4 / 2.9 s |
| 10,000 | `all` | 38d99c35a | 33,637 | 12 s | 5.1 / 5.8 s |
| 10,000 | `all` | f423e84f5 | 0 | 5 s | 3.8 / 4.3 s |
| 20,000 | split | f423e84f5 | 0 | 12 s | 8.9 / 10.2 s |

The connect time is that of the attempt that got in, so it leaves out what a worker at 38d99c35a spent on
refused attempts. What takes the time now is the machine, 3.2 to 3.4 of 4 cores, and the database pool of
the gateway: each connect still writes its row, settles earlier tasks and writes an audit event. A
registration write that waits 5 s for the pool refuses its stream, so a larger storm or a smaller machine
can still see refusals.

**More runs.** 800 runs a second from one project go over its enqueue limit
(`BACKPRESSURE_DEFAULT_REFILL_PER_SEC`, 500). More database connections do not change that. With the
limit out of the way the machine is full (3.9 of 4 cores) and runs wait 7 s to be claimed, while dispatch
p99 stays at 29 ms and heartbeats at 2.5 s.

**Stray refusals.** The 8 refused triggers came within 40 ms of each other. Each had waited 75 ms, then the
default of `DB_BACKPRESSURE_MAX_WAIT`, for a place on the trigger pool. The run at
5f4ec1dd6 did not record which limit refused its 231 triggers; in a run just before it, refusals came in
bursts while the database stalled. The test allows 1%. A refused trigger gets a 429 and stores nothing:
the runs of that run are exactly the accepted triggers.

**The liveness write touches indexes.** None of its updates is HOT in any run, because
`stream_lease_expires_at` and `last_seen_at` are both indexed. It also writes about 1.5 rows for each
heartbeat, since `last_seen_at` is refreshed on a clock of its own.
