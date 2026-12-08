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

## Plan-repo rows this run informs

LOAD-001, LOAD-009, LOAD-011, LOAD-013, LOAD-014, LOAD-033. The plan repository is not edited
from this tree; the row text was handed over in the round report.
