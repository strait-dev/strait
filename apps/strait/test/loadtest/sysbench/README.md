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
  `start` is trigger to the first call at the customer endpoint. `handoff` is a workflow step, or a
  chained run, behind its predecessor. `delivery` is the customer answering to the first webhook
  attempt. `resume` is an event send to the next step starting. `read` is an API read. `stream` is a
  run ending to its SSE event arriving.
- **Cost per unit:** statements, commits and WAL bytes per run from `pg_stat_statements`,
  `pg_stat_database` and `pg_current_wal_lsn()` over the load window plus the drain; server CPU from
  `/proc`; Postgres CPU from its container cgroup; peak connections. The harness's own queries are
  tagged and left out.
- **Unfinished work:** runs the load accepted that never finished. Completed runs are read from the
  database, never from the endpoint's count.

Every run uses a fresh database and a fresh server, and the binaries alternate order from one
scenario and round to the next. Figures are medians of the rounds.

## Layout

| File | Holds |
|---|---|
| `main.go` | The flags, and the choice between a scenario run, a capacity run and a report. |
| `scenarios.go`, `workflows.go` | The scenarios of the comparison run (`a-http-fast`, `b-tenants`, `c-chain`, `c-fanout`, `d-schedules`, `e-slow`, `f-api`, and their pool and rate variants). |
| `capacity*.go` | The capacity areas, one file per family, and the step ladder in `capacity.go`. |
| `capacity.sh`, `compare.sh` | Build the refs, run, and render. |
| `stack.go`, `runner.go`, `endpoint.go`, `client.go` | Postgres and Redis containers, the server process, the customer endpoint, the API client. |
| `sequin.go` | A stub of the change data capture service that the pre-v2 baseline needs at start. It reports healthy and returns nothing, so its cost is in neither binary. |
| `report.go`, `capacity_report.go`, `stats.go` | Results to markdown and JSON. |
| `ledger/` | Recorded runs and what to trust in each: [ledger/README.md](ledger/README.md). |

## Run it

From `apps/strait`, with Docker running. A box of another size gives figures that compare only with
each other.

**Compare binaries on named scenarios.** `compare.sh` builds each git ref, runs the scenarios for the
given rounds and renders the report:

```bash
test/loadtest/sysbench/compare.sh -s a-http-fast-300-pool200 -r 2 master=master v2-old=950e5aa80 v2-new=v2-local
```

The label `master` is the baseline the report compares against; with none, the first label in
alphabetical order is. Output goes under `.strait/bench` (gitignored). To drive the command by
hand:

```bash
go build -o .strait/bench/sysbench ./test/loadtest/sysbench
.strait/bench/sysbench -list                     # scenarios and capacity areas
.strait/bench/sysbench -bin master=.strait/bench/strait-master -bin v2=.strait/bench/strait-v2 \
  -scenarios a-http-fast-300,c-chain -rounds 2 -out .strait/bench/results
.strait/bench/sysbench -report -out .strait/bench/results > report.md
```

`-scale-duration`, `-scale-rate` and `-scale-size` shrink a run for a quick pass, and
`-env KEY=VALUE` sets a server setting for every run (it wins over the scenario's own, for example
`DB_MAX_CONNS=100`). The report flags each figure where a binary is more than 10 percent worse than
the baseline. A full scenario set takes about 40 minutes a round on 4 vCPU.

**Run the capacity matrix.** `capacity.sh` builds four refs (`master`, `v2-before`, `v2-evening`,
`v2-final`), runs every area as a step load on each, and writes `docs/perf/capacity.md` and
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
One round of every area takes about an hour on 4 vCPU and 8 GB, so nothing else should run on the box.
A partial run (`-a`, `-c`) replaces only the cells it measures. `LOADDIAG_DIR=<dir>` makes a cell
record Postgres statistics, profiles and the outbox state.

`z-idle` measures a server with no load (60 seconds after a 20 second settle) and reports
`commits_per_sec` and `statements_per_sec`, as every scenario does. To see where commits come from,
set `SYSBENCH_PG_LOG_DIR=<dir>`: Postgres then logs every statement and the run writes
`<dir>/<scenario>__<binary>__r<round>.pglog`, and `ledger/txsources.py <window seconds> <file>`
groups it into transactions by source. A notification wakes every listening backend and each
commits, which no statement log shows, so compare the transaction total with `commits_per_sec`.
The `a-http-fast-10`, `-50` and `-500` scenarios are the light and saturated ends of the HTTP run
rate.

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
- **Invalid cell:** an endpoint circuit tripped, so the customer endpoint was the limit. It is not
  compared.
- **Verdict:** better above +10 percent maximum load, worse below -10 percent, and when the maximums
  match, by start p99 at the common load. The report compares the head column D with A, B and C, on
  the median of the rounds.
- **Rounds and noise:** a figure is the median of the rounds with the lowest to the highest in
  brackets. A column is noisy when its rounds' maximum load differs by more than 2x, or the p99 of
  the latency the area is about by more than 2x and 10 ms.
- **Stage latencies:** on v2 a start is split at the stamps the database keeps, into trigger to
  queued, queued to claimed and claimed to endpoint; master has no such stamps, so those rows are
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
