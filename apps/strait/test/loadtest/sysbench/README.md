# sysbench

The whole-system benchmark. It is a command, not a test: it starts prebuilt `strait` binaries
against one real Postgres and one real Redis, drives them through the HTTP API (and gRPC for the
worker areas), serves the customer endpoint itself, and writes what each run cost. Use it to
answer "does this build hold a given load, and what does a run cost in statements, commits, WAL and
CPU" for one binary or for several side by side. The in-process load tests in `test/loadtest` and
`internal/loadtest` answer other questions; see [testing](../../../docs/testing.md).

## What it measures

- **Throughput and shedding:** triggers accepted per second, runs completed per second, and the
  error and `429` rates. A `429` is a shed request, not an error.
- **Stage latencies:** each area names the stages that matter and reports p50, p95 and p99 for them.
  `start` is trigger to the first call at the customer endpoint. `handoff` is a pipeline step, or a
  chained run, behind its predecessor. `delivery` is the customer answering to the first webhook
  attempt. `resume` is an event send to the next step starting. `read` is an API read. `stream` is a
  run ending to its SSE event arriving.
- **Cost per unit:** statements, commits and WAL bytes per run from `pg_stat_statements`,
  `pg_stat_database` and `pg_current_wal_lsn()` over the load window plus the drain; server CPU from
  `/proc`; Postgres CPU from its container cgroup; peak connections. The harness's own queries are
  tagged and left out.
- **Unfinished work:** runs the load accepted that never finished. Completed runs are read from the
  database, never from the endpoint's count.
- **Queue health:** every 5 seconds, the dead rows, size and vacuums of each table on the path of a
  run, the oldest snapshot, the ticks the queue's consumer has not read, the size of a batch, and the
  p99 wait for a claim. A number that rises past its limit fails the run. What each one says, and how
  it is judged, is in [queue-health.md](../../../docs/perf/queue-health.md).

Every run uses a fresh database and a fresh server, and the binaries alternate order from one
scenario and round to the next. Figures are medians of the rounds.

## Layout

| File | Holds |
|---|---|
| `main.go` | The flags, and the choice between a scenario run, a capacity run and a report. |
| `paths.go` | The `g-paths` scenarios and the database delay. |
| `scenarios.go`, `pipelines.go` | The scenarios of the comparison run (`a-http-fast`, `b-tenants`, `c-chain`, `c-fanout`, `d-schedules`, `e-slow`, `f-api`, and their pool and rate variants). |
| `capacity*.go` | The capacity areas, one file per family, and the step ladder in `capacity.go`. |
| `capacity.sh`, `compare.sh` | Build the refs, run, and render. |
| `stack.go`, `runner.go`, `endpoint.go`, `client.go` | Postgres and Redis containers, the server processes, the customer endpoint, the API client. |
| `topology.go` | Which processes a server is made of, and what an older binary calls their modes. |
| `machine.go` | The machine the server, Postgres and Redis run on: this one, or another over ssh. |
| `health.go`, `health-thresholds.json` | The queue health sampler, how a rise is judged, and the limits. |
| `sequin.go` | A stub of a service that a 1.x build needs at start. It reports healthy and returns nothing, so its cost is in neither binary. |
| `report.go`, `capacity_report.go`, `stats.go` | Results to markdown and JSON. |
| `ledger/` | Recorded runs and what to trust in each: [ledger/README.md](ledger/README.md). |

## Run it

From `apps/strait`, with Docker running. A box of another size gives figures that compare only with
each other.

**Compare binaries on named scenarios.** `compare.sh` builds each git ref, runs the scenarios for the
given rounds and renders the report:

```bash
test/loadtest/sysbench/compare.sh -s a-http-fast-300-pool200 -r 2 base=v2.0.0 new=HEAD
```

A build labeled `master` is the baseline the report compares against; with none, the first label in
alphabetical order is. Output goes under `.strait/bench` (gitignored). To drive the command by
hand:

```bash
go build -o .strait/bench/sysbench ./test/loadtest/sysbench
.strait/bench/sysbench -list                     # scenarios and capacity areas
.strait/bench/sysbench -bin base=.strait/bench/strait-base -bin new=.strait/bench/strait-new \
  -scenarios a-http-fast-300,c-chain -rounds 2 -out .strait/bench/results
.strait/bench/sysbench -report -out .strait/bench/results > report.md
```

`-scale-duration`, `-scale-rate` and `-scale-size` shrink a run for a quick pass, and
`-env KEY=VALUE` sets a server setting for every run (it wins over the scenario's own, for example
`DB_MAX_CONNS=100`). The report flags each figure where a binary is more than 10 percent worse than
the baseline. A full scenario set takes about 40 minutes a round on 4 vCPU.

**Run a server as several processes.** `-topology api=1,engine=3,gateway=1` starts five processes of
the one binary, each on its own ports, against the one database. Triggers and reads are spread over
the `api` processes and worker streams go to the first `gateway`. The modes are `api`, `engine`,
`gateway` and `all`; the default is `all=1`. A binary that predates `engine` and `gateway` refuses
them, and the harness then starts `worker` and `api` in their place, so one command still compares it
with a later one. Server CPU and memory are the sum of the processes. Each process has its own
database pool, and the Postgres of the harness takes 400 connections, so the processes times
`DB_MAX_CONNS` (50 by default) has to stay under that.

Server CPU is also kept for each mode (`server_cpu_pct_<mode>` in a scenario,
`server_cpu_pct_of_one_core_by_mode` in a capacity step). `server_box_busy_pct` is how busy the whole
box was, and `server_box_stolen_pct` how much of it the host gave to other virtual machines.

**Compare shapes or settings of one binary.** Give the binary several labels. `-topology-of
label:topology` and `-env-of label:KEY=VALUE` then apply to one label, and the labels take turns from
round to round as binaries do:

```bash
S=.strait/bench/strait
.strait/bench/sysbench -bin all=$S -bin split=$S -topology-of split:api=1,engine=1,gateway=1 \
  -scenarios a-http-open-300,a-http-open-600 -rounds 3 -scale-duration 0.2 -out .strait/bench/shapes
.strait/bench/sysbench -bin base=$S -bin tick20=$S -env-of tick20:QUEUE_PGQUE_TICK_INTERVAL=20ms \
  -scenarios z-idle,a-http-fast-50 -rounds 3 -out .strait/bench/ticks
```

**Run the load from another machine.** By default the generator and the customer endpoint take CPU
from the server they measure. `-server-host user@address` starts the server, Postgres and Redis on
that machine over ssh, and the load stays here. The other machine needs:

- the binaries at the same path as here, Docker for that user, and `ssh` without a password;
- a private address that both sides reach on every port, such as a WireGuard link. Postgres, Redis
  and the server listen on it with the fixed secrets of the harness, so never give a public address;
- `tc` and a password-less `sudo` when `-database-delay` is set.

Stage latencies compare the clock of the database with the clock of the generator. The run measures
the difference between the two and corrects for it, so the round trip between the machines is the
smallest latency it can tell apart. Results of such a run have `generator_apart`.

**Hold one load for long.** `-loads` replaces the ladder of every rate area and `-scale-duration`
stretches the 12 second step. This is 30 minutes at 300 triggers a second:

```bash
.strait/bench/sysbench -capacity -bin v2-final=.strait/bench/strait-new -areas 01-http-runs -configs default \
  -loads 300 -scale-duration 150 -topology api=1,engine=3,gateway=1 -out .strait/bench/soak
```

The command ends with status 3 when every result is written and a queue health limit broke.
`-health-gate` names the binaries that count, and `-health-thresholds` reads the limits from another
file.

**Compare what one path takes from another.** The `g-paths` scenarios offer triggers, reads of
the API (run detail and run list) and the calls of running runs (heartbeat, checkpoint, complete) at
once, and report the latency of each with its refused (`<path>_refused`) and failed calls. Use them
for a change to a connection pool, and repeat them with a database that is not next to the server:
`-database-delay 3ms` adds that much to every round trip to Postgres (Linux with `tc` and a
password-less `sudo`). `SYSBENCH_FSYNC=on` makes a commit reach the disk; check the disk first, because a shared one that
stalls decides the p99 of every shape. They run 2,000 runs and
analyze the tables before the measured load: on an empty table Postgres picks plans that read all of
it, and how long those lived decided the result of a round.

```bash
SYSBENCH_FSYNC=on .strait/bench/sysbench -bin base=.strait/bench/strait-base -bin new=.strait/bench/strait-new \
  -scenarios g-paths-100,g-paths -rounds 5 -database-delay 3ms -out .strait/bench/paths
```

**Run the capacity matrix.** `capacity.sh` builds four refs under four fixed labels (`master`, `v2-before`, `v2-evening`,
`v2-final`; the last is the build under test), runs every area as a step load on each, and writes `docs/perf/capacity.md` and
`capacity.json`:

```bash
test/loadtest/sysbench/capacity.sh                          # all areas, default and pool200, one round
test/loadtest/sysbench/capacity.sh -r 3 -1 05-dag-5level,11-sse-1000   # three rounds, two areas in one
test/loadtest/sysbench/capacity.sh -a 01-http-runs -c default master=ac094a3c8 v2-before=950e5aa80 v2-evening=f35d1942b v2-final=HEAD
test/loadtest/sysbench/capacity.sh -b -R -r 3               # use the binaries in the out directory and resume
test/loadtest/sysbench/capacity.sh -s                       # render again from the recorded cells
```

`-r` repeats every cell, each round on a fresh database and server; round one measures every area
before round two starts, so a run that stops early still holds a complete round, and the order of the
binaries rotates from round to round. The report gives the median of the rounds with the lowest to
the highest, and marks a column noisy when its rounds disagree by more than 2x. Postgres counts with
`pg_stat_statements.track=top` (`SYSBENCH_STATEMENT_TRACK`), so a statement is a client round trip.
One round of every area takes over an hour on 4 vCPU and 8 GB, so nothing else should run on the box.
`SYSBENCH_TOPOLOGY` sets `-topology` for every server. The script writes the report first and then
fails when a queue health limit broke on `v2-final`.
A partial run (`-a`, `-c`) replaces only the cells it measures. `LOADDIAG_DIR=<dir>` makes a cell
record Postgres statistics, profiles and the outbox state.

`z-idle` measures a server with no load (60 seconds after a 20 second settle) and reports
`commits_per_sec` and `statements_per_sec`, as every scenario does. To see where commits come from,
set `SYSBENCH_PG_LOG_DIR=<dir>`: Postgres then logs every statement and the run writes
`<dir>/<scenario>__<binary>__r<round>.pglog`, and `ledger/txsources.py <window seconds> <file>`
groups it into transactions by source. A notification wakes every listening backend and each
commits, which no statement log shows, so compare the transaction total with `commits_per_sec`.
The `a-http-fast-10`, `-50` and `-500` scenarios are the light and saturated ends of the HTTP run
rate. The `a-http-open-300` to `-1600` scenarios lift the limit of 500 new runs a second on a
project, so a rate above it measures the server.

## Read a capacity cell

A cell is one area on one binary at one configuration (`default`, or `pool200` for `DB_MAX_CONNS=200`
where the area has a tuned row). The offered load rises one step at a time, each step holding for
`stepHold` (12 s) on one server, until a step breaks the objective.

- **Objective, rate areas:** p99 of every stage latency the area names under 1 s, no errors, shed
  under 1 percent, and every accepted unit finished.
- **Objective, burst areas** (a batch offered at once: fan-outs, schedules due together, an event
  resuming many waits, SSE streams): the whole batch finishes within the area's budget (30 s
  unless the area names its own), and for streams the stream p99 stays under 1 s.
- **Max sustainable load** is the last step that held; zero means the first step already missed. A
  step is a factor of 1.5 to 2 apart, so a maximum is good to one step only, and a step that sheds 1.5
  percent against the 1 percent limit decides the whole row.
- **Common load** is the first step. Latencies, the cost columns and the shed and error rates are
  compared there, because every binary held it.
- **Last row, "First step that broke":** the load and the objective that failed (`shed 2.0%`, `start
  p99 1593 ms`, `N of M units unfinished`).
- **Queue health:** the table after the summary has the numbers of the highest load D held, first
  third to last third, and `capacity.json` has them for every step. A 12 second step is too short to
  judge a rise, so the matrix checks only the limits that have a maximum.
- **Every area raises one limit:** a project starts at most 500 runs a second by default, and most
  areas have one project, so they raise `BACKPRESSURE_DEFAULT_MAX_TOKENS` and
  `BACKPRESSURE_DEFAULT_REFILL_PER_SEC`. Without that, 650 triggers/s, 12 chains of 50 a second,
  10,000 schedules due at once and 1,500 resumed waits all measure refusals.
- **The event area sends more than once above 1,000 waits:** one request by prefix resolves at most
  1,000 (`sends` in the raw step counts them).
- **Invalid cell:** an endpoint circuit tripped, so the customer endpoint was the limit, or a step
  broke while the host took more than 5 percent of the CPU from the box (`box_stolen_pct`), so a
  neighbour was. It is not compared. Delete its file and run again with `-resume`, on another box if
  the host stays busy.
- **Verdict:** better above +10 percent maximum load, worse below -10 percent, and when the maximums
  match, by start p99 at the common load. The report compares the head column D with A, B and C, on
  the median of the rounds.
- **Rounds and noise:** a figure is the median of the rounds with the lowest to the highest in
  brackets. A column is noisy when its rounds' maximum load differs by more than 2x, or the p99 of
  the latency the area is about by more than 2x and 10 ms.
- **Stage latencies:** a start is split at the stamps the database keeps, into trigger to
  queued, queued to claimed and claimed to endpoint. A 1.x build has no such stamps, so those rows are
  empty for it.

The numbers themselves live in [docs/perf/capacity.md](../../../docs/perf/capacity.md) and
`capacity.json`, with the notes on method and decisions in `capacity-notes.md`; copy none of them
into a README.

## Ledger conventions

A run worth keeping goes under `ledger/<date>` (add a suffix such as `-pool200` or `-rerun` when
the date repeats): the generated `report.md` and one raw file per
`<scenario>__<label>__r<round>.json`. Add a row to the table in
[ledger/README.md](ledger/README.md) with both builds' commits and the machine, and a section that
says what to trust and what not to. Raw files are JSON and the root `biome.json` covers JSON, so
format them before committing:

```bash
bunx biome format --write apps/strait/test/loadtest/sysbench/ledger
```

Then run `bunx biome check .` from the repo root. A run whose raw files are not kept says so in its
row.

## What not to do

- Do not read a figure from one round, or from a run on a box that something else shared. State the
  box and the rounds next to every number.
- Do not compare binaries that ran on different days as if they were interleaved; say so in the
  ledger section when they were not.
- Do not copy a figure into a README or a doc outside `docs/perf` and the ledger. They go stale at
  the next head.
- Do not tune the harness to flatter a build: a change to a scenario, a step ladder or an objective
  invalidates the older cells, and the capacity report must be rerun whole.
- Do not add a scenario that needs a binary-specific path. A binary that cannot run an area reports
  why (`Needs`) and the cell is skipped.
