# System benchmark ledger

Recorded runs of `test/loadtest/sysbench`, the end-to-end benchmark that drives two prebuilt
`strait` binaries (the pre-v2 baseline and a v2 build) against the same Postgres and Redis.
Each dated directory holds the generated `report.md` and one raw result file per
`<scenario>__<binary>__r<round>.json`. Regenerate a report from raw files with:

```bash
go run ./test/loadtest/sysbench -report -out test/loadtest/sysbench/ledger/<date> > report.md   # from apps/strait
```

The method, flags, and scenario list are in `docs/testing.md` and `main.go`. This file records
what each run measured and what to trust in it.

## Runs

| Date | Baseline (master) | v2 | Machine | Report |
|---|---|---|---|---|
| 2026-12-08 | `ac094a3c8` | `950e5aa80` (v2-local) | 4 vCPU, 8 GB sandbox; Postgres 18 and Redis 8 in Docker on the same host | [report](2026-12-08/report.md) |
| 2026-12-08, 200 connections | `ac094a3c8` | `950e5aa80` (v2-old), `280f54ffd` (v2-new, one connection trigger), `798bf1640` (v2-head) | same host | [report](2026-12-08-pool200/report.md) |
| 2026-12-08, sharded usage rows | `7250b0541` (v2-local) | `9f77c1ddc` (v2-p3-perf-admission-3) | same host | the section below; raw files not kept |
| 2026-12-09, budget counter shards | `304f87829` (v2-local) | `df73d0b92` (v2-p3-perf-admission-4) | same host | raw files in [2026-12-09](2026-12-09) and [2026-12-09-rerun](2026-12-09-rerun); the section below |
| 2026-12-13, capacity of one process | none | `7a73570ca` | 4 vCPU, 8 GB sandbox; Postgres 19 and Redis in Docker on the same host | [report](2026-12-13/capacity.md); raw files not kept |
| 2026-12-13, split processes, ticks, pools, slots and long runs | none | `7a73570ca` | the server, Postgres 19 and Redis on one such sandbox, the load on another | [capacity notes](../../../../docs/perf/capacity-notes.md#split-processes-ticks-pools-and-a-long-run); raw files not kept |

## Method that applies to every run

- One Postgres (`fsync=off`, `wal_level=logical`, `max_connections=400`, `pg_stat_statements`)
  and one Redis. A fresh database per scenario, binary, and round.
- Binaries alternate order from round to round. Figures in the report are medians across
  rounds, with the min to max range in parentheses when rounds disagree.
- Open-loop load (vegeta) for the trigger scenarios, so a slow server does not slow the offered
  rate. The customer endpoint is local and records the first call per run id, which gives
  trigger to start and, for pipelines, completion to next step.
- Runs completed are read from the database: `runs.state` on v2 and
  `job_run_terminal_state.status` on master (master leaves `job_runs` rows queued).
- Round trips and WAL per run come from `pg_stat_statements`, `pg_stat_database`, and
  `pg_current_wal_lsn()` over the load window plus drain; the harness queries are tagged and
  excluded. CPU comes from `/proc` for the server and from the Postgres container cgroup.
- Master needs a Sequin endpoint at start; the harness serves a fake one that reports healthy
  and returns no data, so Sequin cost is excluded from both binaries.
- Default pool size is `DB_MAX_CONNS=50` for both binaries. Scenarios with a `-pool100` or
  `-pool200` suffix raise it; `-100` and `-300` suffixes lower the offered rate.

## 2026-12-08: what to trust

- Scenarios at 1,000 triggers per second with the default pool are bimodal on both binaries.
  A burst fills the API pool, database admission control sheds with 429, and in some rounds the
  server wedges for the rest of the window (a transaction holds one connection while waiting
  for a second from the same pool). The median of two such rounds is not a throughput number.
  Read the range, not the median, and prefer `a-http-fast-100` and the pipeline scenarios for a
  like-for-like comparison.
- `a-http-fast-100`, `c-chain`, and `c-fanout` have three rounds. The others have two.
- `d-schedules` on master never starts a run: the scheduler holds an advisory-lock connection
  and needs a second one, and 10,000 due schedules exhaust the pool. The harness stops waiting
  after 60 seconds with no progress and records the scenario as stalled.
- Clients in the API mix back off on 429 using `Retry-After`. Pipeline trigger setup retries
  429 up to eight times. Neither hides the refusals: both are counted in the 429 rate.
- Job creation is limited to 30 per minute per address. Setup uses `TRUSTED_PROXIES` and a
  distinct `X-Forwarded-For` per request, which does not touch the measured path.

## 2026-12-08, 200 connections: what to trust

- `master`, `v2-old` and `v2-new` alternated order within each round. `v2-head` ran alone
  afterwards against the same database image, so its figures are not interleaved with
  master's; the report still compares it with the master rounds of the first batch.
- `v2-new` is `280f54ffd` plus only harness commits, so its engine code is that of
  `280f54ffd`. The report labels the builds `v2-old`, `v2-new` and `v2-head`.
- The 300 per second scenarios sit well under what each binary completes at 200 connections,
  so a shed rate above a few percent there is a finding, not a pool limit.
- The `a-http-fast-300-pool200` scenario uses one project and one job, which is what exposes a
  per project row lock. `b-tenants-300-pool200` and `b-tenants-pool200` spread the same load
  over 10 projects with a concurrency limit of 5 per job.

## 2026-12-08, sharded usage rows: what to trust

Compares v2-local `7250b0541` (label `base`) with `9f77c1ddc` (label `new`), the build that
spreads `usage_daily` over shard rows, folds the cost transaction to one `set_config`, and
drops `SKIP LOCKED` from the cost and lease paths. Two rounds, the order alternating. Both
scenarios run 300 triggers per second against one project and one job for 120 seconds.

| Scenario | base runs/s | base start p99 | new runs/s | new start p99 |
|---|---|---|---|---|
| `a-http-fast-300` | 298.9 | 127 ms (62 to 193) | 297.7 | 1049 ms (67 to 2030) |
| `a-http-fast-300-pool200` | 297.7 | 71 ms | 298.9 | 67 ms |

- The 2030 ms start p99 is round 1 of `a-http-fast-300` on `new`, the first run of the whole
  batch, and it ran first in its round. Round 2 of the same scenario reads 67 ms on `new`
  against 62 ms on `base`. The median of two rounds shows a regression that the second round
  does not reproduce; treat the cold first run as a warm up artifact, and rerun with a
  throwaway first round before reading the start p99 of this scenario.
- Statements per run fall by about 10 percent (61.1 to 55.1, and 58.1 to 52.1 at 200
  connections), WAL per run by 2 and 13 percent, Postgres CPU per run by 6 and 3 percent.
  Completions per second are equal because the offered rate is below what either build
  completes; this scenario does not show the `usage_daily` row ceiling, `BenchmarkRunCost` does.
- `BenchmarkRunCost` (`internal/usage`, 64 callers on one project, fsync on, four runs each):
  without a budget 935 to 1061 costs/s before and 1814 to 1879 after, round trips per cost 10
  to 8, statements 20 to 14, `set_config` calls 6 to 1. With a budget 843 to 944 costs/s before
  and 609 to 869 after at 10 round trips, 20 to 16 statements, 6 to 1 `set_config`: the budget
  case did not improve, and the budget counter row is the likely next serial point.
- `BenchmarkTrigger` (`internal/rest`, six runs each, benchstat): no significant change in
  ns/op (unlimited 625.8 us to 580.1 us, quota 2.446 ms to 2.546 ms, trigger transaction
  1.574 ms to 1.631 ms, all with p above 0.1). Round trips per trigger 7.014 to 7.000 and
  statements 8.014 to 8.000 on the unlimited path, `set_config` 1.0 on both.

## 2026-12-09, budget counter shards: what to trust

Compares v2-local `304f87829` (label `base`) with `df73d0b92` (label `new`): budget counters
split into 16 shard rows with an admission gate, and the cost write folded into data-modifying
statements (4 round trips per cost). Scenario `a-http-fast-300`, 300 triggers per second against
one project and one job for 120 seconds. Each batch starts with a throwaway round 1 that is
excluded from every figure below; the order of the two builds alternates within the batch.
The first batch is `2026-12-09` (rounds 2 to 4 measured), the second is `2026-12-09-rerun`
(rounds 2 and 3 measured). Both directories keep the throwaway round.

| Build | Measured start p99, ms, in the order run | Median of the five |
|---|---|---|
| `base` | 66, 62, 518, 2126, 19499 | 518 |
| `new` | 63, 15037, 134, 64, 62 | 64 |

- Typical start p99 is 62 to 66 ms on both builds. Each build also produced rounds with a stall
  of many seconds: `base` 2126 ms and 19499 ms, `new` 15037 ms. In a stalled round the p50 and
  p99 of trigger to start move together (`base` round 3 of the rerun reads p50 3620 ms), the
  trigger API p99 stays low, no run is lost, and the 429 rate is 0, so the server accepted work
  the whole time and started it late. The server logs of the stalled round show nothing beyond
  the usual startup warnings. The cause is not found; the stall is not specific to the new
  build, and five rounds each cannot rank the two builds on it. The 1049 ms read of the earlier
  ledger entry was one such cold or stalled round, not a regression of the sharded rows.
- Read the stall rate (2 of 5 rounds on `base`, 1 of 5 on `new`), not the median of five, and
  do not quote either median as a latency figure.
- Statements per run fall from 53 to 54 on `base` to 43 to 46 on `new`, WAL per run by about 7
  percent, Postgres CPU per run by about 25 percent on the unstalled rounds. Completions per
  second are equal at the offered rate.
- `BenchmarkRunCost` (`internal/usage`, 64 callers on one project, fsync on, `-benchtime 4000x`,
  budget counter seeded): with a budget 609 to 869 costs/s before and a median of 1,905 after
  (one run at 1,519; shard rows alone, before the statement fold, about 1,500). Without a budget
  about 1,800 before and a median of 2,215 after. Round trips per cost fall from 8 to 4 without
  a budget and from 9 to 4 with one; statements from 14 to 7 and from 15 to 8. The box is
  CPU bound and noisy, within about 20 percent from run to run.
- Cause of the earlier budgeted regression, from the wait events sampled during the benchmark:
  44 backends waiting on `Lock/transactionid` and 17 on `Lock/tuple`, all on the one
  `cost_budget_counters` row that the budget trigger updated for every cost.

## Plan-repo rows this run informs

LOAD-001, LOAD-009, LOAD-011, LOAD-013, LOAD-014, LOAD-033. The plan repository is not edited
from this tree; the row text was handed over in the round report.
