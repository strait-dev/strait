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

## Method that applies to every run

- One Postgres (`fsync=off`, `wal_level=logical`, `max_connections=400`, `pg_stat_statements`)
  and one Redis. A fresh database per scenario, binary, and round.
- Binaries alternate order from round to round. Figures in the report are medians across
  rounds, with the min to max range in parentheses when rounds disagree.
- Open-loop load (vegeta) for the trigger scenarios, so a slow server does not slow the offered
  rate. The customer endpoint is local and records the first call per run id, which gives
  trigger to start and, for workflows, completion to next step.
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
  Read the range, not the median, and prefer `a-http-fast-100` and the workflow scenarios for a
  like-for-like comparison.
- `a-http-fast-100`, `c-chain`, and `c-fanout` have three rounds. The others have two.
- `d-schedules` on master never starts a run: the scheduler holds an advisory-lock connection
  and needs a second one, and 10,000 due schedules exhaust the pool. The harness stops waiting
  after 60 seconds with no progress and records the scenario as stalled.
- Clients in the API mix back off on 429 using `Retry-After`. Workflow trigger setup retries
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
- `BenchmarkTrigger` (`internal/api`, six runs each, benchstat): no significant change in
  ns/op (unlimited 625.8 us to 580.1 us, quota 2.446 ms to 2.546 ms, trigger transaction
  1.574 ms to 1.631 ms, all with p above 0.1). Round trips per trigger 7.014 to 7.000 and
  statements 8.014 to 8.000 on the unlimited path, `set_config` 1.0 on both.

## Plan-repo rows this run informs

LOAD-001, LOAD-009, LOAD-011, LOAD-013, LOAD-014, LOAD-033. The plan repository is not edited
from this tree; the row text was handed over in the round report.
