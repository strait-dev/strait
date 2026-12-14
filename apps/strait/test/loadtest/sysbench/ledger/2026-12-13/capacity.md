# Capacity matrix of 7a73570ca

Only column D was run, in two or three rounds (schedules in one). It is `7a73570ca` with one `all` process.
The [capacity notes](../../../../../docs/perf/capacity-notes.md#capacity-of-one-process-with-higher-ladders)
compare it with the recorded matrix. The raw `capacity.json` is not kept.

Generated 2026-12-13T17:38:12Z on one box of 4 vCPU and 8 GB shared by the server, Postgres, Redis, the load generator and the customer endpoint. Read every figure as relative to the other columns, not as what a production node does.

Columns: **A** is master, **B** is v2-before, **C** is v2-evening, **D** is v2-final.

Objective for a rate area: p99 trigger to start under 1s, no errors, shed under 1%, every accepted unit finished.

Objective for a burst area: no errors, shed under 1%, the whole batch finished within its budget (30s unless the area says otherwise).

A verdict compares the maximum sustainable load of D with the other column: better above +10%, worse below -10%, and when the maximum is the same, by start p99 at the common load. A cell with a tripped endpoint circuit is invalid and is not compared.

Every cell is measured in rounds, each on a fresh database and server. A figure is the median of the rounds, with the lowest to the highest in brackets when they differ. A column is noisy when its rounds disagree by more than 2x in maximum load, or by more than 2x and 10 ms in the p99 of the latency the area is about; a verdict that reads a noisy column says so.

Postgres counted with pg_stat_statements.track=top, so statements are counted per client round trip and the statements a function runs inside one are not counted.

## Summary

| Area | Unit | A max | B max | C max | D max | D vs A | D vs B | D vs C |
|---|---|---:|---:|---:|---:|---|---|---|
| HTTP job runs, trigger to start to complete | triggers/s | not run | not run | not run | 800 (800 to 1600) | n/a (not run) | n/a (not run) | n/a (not run) |
| Worker-mode runs over 100 gRPC streams | triggers/s | not run | not run | not run | 800 (600 to 1200) | n/a (not run) | n/a (not run) | n/a (not run) |
| Worker-mode runs over 1,000 gRPC streams | triggers/s | not run | not run | not run | 800 (800 to 1200) | n/a (not run) | n/a (not run) | n/a (not run) |
| Workflow chain of 50 steps | chains/s | not run | not run | not run | 32 (16 to 32) noisy | n/a (not run) | n/a (not run) | n/a (not run) |
| Workflow fan-out 1,000 wide | fan-outs started together | not run | not run | not run | 8 | n/a (not run) | n/a (not run) | n/a (not run) |
| Workflow DAG: 5 levels with fan-in | runs/s | not run | not run | not run | 80 | n/a (not run) | n/a (not run) | n/a (not run) |
| Workflow DAG: a diamond | runs/s | not run | not run | not run | 200 (100 to 200) | n/a (not run) | n/a (not run) | n/a (not run) |
| Schedules: 10,000 due at once and steady cron | schedules due at once | not run | not run | not run | 50000 | n/a (not run) | n/a (not run) | n/a (not run) |
| Event send that resumes N waiting runs | waiting runs resumed by one event | not run | not run | not run | 16000 (8000 to 24000) noisy | n/a (not run) | n/a (not run) | n/a (not run) |
| Job chaining: a completed job triggers the next | chains/s | not run | not run | not run | 600 (300 to 800) noisy | n/a (not run) | n/a (not run) | n/a (not run) |
| Webhook deliveries: run completed to first attempt | triggers/s | not run | not run | not run | 600 | n/a (not run) | n/a (not run) | n/a (not run) |
| API reads under load: run list, run detail, dashboard | reads/s | not run | not run | not run | 1200 (800 to 1600) | n/a (not run) | n/a (not run) | n/a (not run) |
| Live updates: 1,000 SSE streams | streams open together | not run | not run | not run | 8000 | n/a (not run) | n/a (not run) | n/a (not run) |
| Live updates: 10,000 SSE streams | streams open together | not run | not run | not run | 25000 | n/a (not run) | n/a (not run) | n/a (not run) |
| Multi-tenant: 10 projects with run limits | triggers/s | not run | not run | not run | 800 | n/a (not run) | n/a (not run) | n/a (not run) |

## Cost per unit at the common load

The first step of every ladder is the load all columns share. Statements are per unit of that step; CPU is Postgres CPU milliseconds per unit.

| Area | Statements A | Statements B | Statements C | Statements D | PG CPU ms A | PG CPU ms B | PG CPU ms C | PG CPU ms D |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| HTTP job runs, trigger to start to complete | n/a | n/a | n/a | 27.3 | n/a | n/a | n/a | 5.92 |
| Worker-mode runs over 100 gRPC streams | n/a | n/a | n/a | 29.7 | n/a | n/a | n/a | 5.38 |
| Worker-mode runs over 1,000 gRPC streams | n/a | n/a | n/a | 33.0 | n/a | n/a | n/a | 8.93 |
| Workflow chain of 50 steps | n/a | n/a | n/a | 25.3 | n/a | n/a | n/a | 7.93 |
| Workflow fan-out 1,000 wide | n/a | n/a | n/a | 8.75 | n/a | n/a | n/a | 2.39 |
| Workflow DAG: 5 levels with fan-in | n/a | n/a | n/a | 26.1 | n/a | n/a | n/a | 5.96 |
| Workflow DAG: a diamond | n/a | n/a | n/a | 38.0 | n/a | n/a | n/a | 6.30 |
| Schedules: 10,000 due at once and steady cron | n/a | n/a | n/a | 5.39 | n/a | n/a | n/a | 0.72 |
| Event send that resumes N waiting runs | n/a | n/a | n/a | 8.56 | n/a | n/a | n/a | 3.82 |
| Job chaining: a completed job triggers the next | n/a | n/a | n/a | 30.4 | n/a | n/a | n/a | 7.93 |
| Webhook deliveries: run completed to first attempt | n/a | n/a | n/a | 46.2 | n/a | n/a | n/a | 10.9 |
| API reads under load: run list, run detail, dashboard | n/a | n/a | n/a | 3.68 | n/a | n/a | n/a | 1.72 |
| Live updates: 1,000 SSE streams | n/a | n/a | n/a | 6.96 | n/a | n/a | n/a | 1.27 |
| Live updates: 10,000 SSE streams | n/a | n/a | n/a | 4.41 | n/a | n/a | n/a | 0.15 |
| Multi-tenant: 10 projects with run limits | n/a | n/a | n/a | 25.0 | n/a | n/a | n/a | 7.16 |

## Queue health

How the tables and the queue of D moved over the highest load each area held. [queue-health.md](../../../../../docs/perf/queue-health.md) says how to read the numbers, and capacity.json has the rest of them.

| Area | Load | Run rows dead | Slot rows dead | Oldest snapshot (s) | Unread ticks | Events in a batch | Wait for a claim p99 (ms) | Verdict |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| HTTP job runs, trigger to start to complete | 800 | 0.43 to 0.44 | 19724 to 26766 | 0 to 0.00 | 0 to 0 | 7.97 to 9.06 | 17.5 to 16.6 | too short to judge a rise |
| Worker-mode runs over 100 gRPC streams | 800 | 0.38 to 0.42 | 12689 to 20383 | 0 to 0 | 0 to 0 | 6.94 to 8.52 | 41.7 to 100 | too short to judge a rise |
| Worker-mode runs over 1,000 gRPC streams | 800 | 0.40 to 0.43 | 13976 to 21682 | 0 to 0.01 | 0 to 1 | 7.90 to 8.62 | 48.9 to 54.6 | too short to judge a rise |
| Workflow chain of 50 steps | 32 | 0.10 to 0.23 | 4443 to 29058 | 0.00 to 0 | 0 to 0 | 8.90 to 8.43 | 26.3 to 20.4 | too short to judge a rise |
| Workflow fan-out 1,000 wide | 8 | 0.51 to 0.51 | 15716 to 22044 | 0 to 0.01 | 0 to 0 | 5.32 to 4.67 | 20.7 to 24.6 | too short to judge a rise |
| Workflow DAG: 5 levels with fan-in | 80 | 0.52 to 0.52 | 9174 to 17296 | 0 to 0.00 | 0 to 0 | 8.12 to 9.18 | 16.1 to 17.3 | too short to judge a rise |
| Workflow DAG: a diamond | 200 | 0.35 to 0.42 | 6030 to 13502 | 0 to 0.00 | 0 to 1 | 7.11 to 9.07 | 20.3 to 20.1 | too short to judge a rise |
| Schedules: 10,000 due at once and steady cron | 50000 | 0.11 to 0.17 | 13517 to 12112 | 0 to 0.01 | 0 to 44.5 | 0 to 576 | 5027 to 4310 | too short to judge a rise |
| Event send that resumes N waiting runs | 24000 | 0.25 to 0.20 | 0 to 12493 | 0.46 to 0.13 | 0 to 19 | 636 to 667 | 852 to 11826 | fail: pgque.tick_lag_secs is 10.2, over its limit of 10 |
| Job chaining: a completed job triggers the next | 600 | 0.47 to 0.49 | 23531 to 35085 | 0 to 0.00 | 0 to 1 | 13.8 to 14.9 | 15.0 to 49.2 | too short to judge a rise |
| Webhook deliveries: run completed to first attempt | 600 | 0.44 to 0.46 | 11212 to 17143 | 0 to 0.01 | 0 to 0 | 6.84 to 6.65 | 15.3 to 20.5 | too short to judge a rise |
| API reads under load: run list, run detail, dashboard | 1600 | 0.00 to 0.00 | 0 to 0 | 0 to 0.00 | 0 to 0 | 0 to 0 | 13.6 to 13.6 | too short to judge a rise |
| Live updates: 1,000 SSE streams | 8000 | n/a | 30 to 30 | 0 to 0 | 0 to 0 | 0.10 to 0 | 31.6 to 31.6 | pass |
| Live updates: 10,000 SSE streams | 25000 | n/a | 30 to 30 | 0 to 0 | 0 to 0 | 0 to 0 | 16.0 to 16.0 | pass |
| Multi-tenant: 10 projects with run limits | 800 | 0.29 to 0.37 | 6292 to 13487 | 0 to 0.00 | 0 to 1 | 13.1 to 9.77 | 15.7 to 27.2 | too short to judge a rise |

## HTTP job runs, trigger to start to complete

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 800 (800 to 1600) | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 799 (799 to 1598) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 9.41 (8.54 to 11.6) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 15.5 (14.4 to 18.8) | n/a | n/a | n/a |
| Stage: trigger to queued (the request, until the run row exists) p50 at common load (ms) | n/a | n/a | n/a | 0.78 (0.60 to 1.19) | n/a | n/a | n/a |
| Stage: trigger to queued (the request, until the run row exists) p99 at common load (ms) | n/a | n/a | n/a | 1.41 (1.21 to 2.47) | n/a | n/a | n/a |
| Stage: queued to claimed (the wait for a claim) p50 at common load (ms) | n/a | n/a | n/a | 7.10 (6.71 to 7.87) | n/a | n/a | n/a |
| Stage: queued to claimed (the wait for a claim) p99 at common load (ms) | n/a | n/a | n/a | 13.0 (12.3 to 14.1) | n/a | n/a | n/a |
| Stage: claimed to endpoint (the dispatch to the customer) p50 at common load (ms) | n/a | n/a | n/a | 1.38 (1.14 to 2.25) | n/a | n/a | n/a |
| Stage: claimed to endpoint (the dispatch to the customer) p99 at common load (ms) | n/a | n/a | n/a | 2.30 (1.78 to 3.78) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 27.3 (27.0 to 27.3) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 11.7 (11.6 to 11.7) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 18224 (18219 to 29598) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 5.92 (5.06 to 9.31) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 2.82 (2.38 to 4.28) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| never_started (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | n/a | n/a | n/a | 3.00 (2.50 to 4.70) | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 3 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 1200: shed 1.5% | | | |

## Worker-mode runs over 100 gRPC streams

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 800 (600 to 1200) | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 799 (574 to 1198) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 24.7 (23.5 to 26.4) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 45.1 (44.9 to 47.4) | n/a | n/a | n/a |
| Stage: queued to claimed (the wait for a claim) p50 at common load (ms) | n/a | n/a | n/a | 22.0 (21.7 to 22.9) | n/a | n/a | n/a |
| Stage: queued to claimed (the wait for a claim) p99 at common load (ms) | n/a | n/a | n/a | 42.1 (42.0 to 43.1) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 29.7 (29.6 to 29.8) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 11.4 (10.9 to 11.5) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 19607 (19525 to 19959) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 5.38 (4.96 to 7.29) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 2.92 (2.65 to 4.07) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| connect_secs (extra) | n/a | n/a | n/a | 0.06 (0.05 to 0.15) | n/a | n/a | n/a |
| streams (extra) | n/a | n/a | n/a | 100 | n/a | n/a | n/a |
| never_started (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | n/a | n/a | n/a | 4.20 (3.51 to 5.26) | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 3 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 1200: shed 16.0%; start p99 1191 ms | | | |

## Worker-mode runs over 1,000 gRPC streams

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 800 (800 to 1200) | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 799 (798 to 1196) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 25.9 (24.1 to 26.9) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 47.6 (45.6 to 49.4) | n/a | n/a | n/a |
| Stage: queued to claimed (the wait for a claim) p50 at common load (ms) | n/a | n/a | n/a | 22.4 (21.5 to 22.8) | n/a | n/a | n/a |
| Stage: queued to claimed (the wait for a claim) p99 at common load (ms) | n/a | n/a | n/a | 43.6 (43.0 to 45.4) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 33.0 (33.0 to 33.1) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 16.5 (16.2 to 16.7) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 143344 (43224 to 261296) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 8.93 (6.41 to 9.06) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 3.82 (2.83 to 4.63) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| connect_secs (extra) | n/a | n/a | n/a | 0.35 (0.25 to 0.39) | n/a | n/a | n/a |
| streams (extra) | n/a | n/a | n/a | 1000 | n/a | n/a | n/a |
| never_started (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | n/a | n/a | n/a | 4.81 (3.82 to 6.46) | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 3 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 1200: shed 6.5% | | | |

## Workflow chain of 50 steps

Load unit: chains/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 32 (16 to 32) | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 803 (764 to 873) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 16.1 (12.4 to 29.0) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 19.2 (16.1 to 82.4) | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | 19.1 (12.1 to 71.1) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 25.3 (25.2 to 31.9) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 10.8 (10.8 to 12.7) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 143624 (22785 to 434232) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 7.93 (7.18 to 18.1) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 2.92 (1.86 to 8.12) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | n/a | n/a | n/a | 50 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 3, noisy (start p99 16.1 to 82.4 ms) | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | held every step | | | |

## Workflow fan-out 1,000 wide

Load unit: fan-outs started together. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 8 | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 367 (315 to 420) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 135 (121 to 150) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 135 (121 to 150) | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | 1649 (1608 to 1691) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 8.75 (8.69 to 8.80) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 2.23 (2.05 to 2.41) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 21216 (20932 to 21499) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 2.39 (2.37 to 2.42) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 1.42 (1.35 to 1.48) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | n/a | n/a | n/a | 1000 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 2 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 12: shed 16.7% | | | |

## Workflow DAG: 5 levels with fan-in

Load unit: runs/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 80 | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 849 (825 to 873) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 8.64 (7.90 to 9.38) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 11.0 (10.8 to 11.3) | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | 23.5 (23.3 to 23.7) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 26.1 (25.7 to 26.4) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 10.2 (10.1 to 10.3) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 198769 (22288 to 375249) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 5.96 (5.07 to 6.85) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 2.14 (1.82 to 2.46) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | n/a | n/a | n/a | 11 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 2 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 120: handoff p99 4040 ms | | | |

## Workflow DAG: a diamond

Load unit: runs/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 200 (100 to 200) | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 762 (370 to 797) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 7.11 (6.87 to 9.43) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 8.70 (8.61 to 16.7) | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | 22.4 (21.5 to 24.6) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 38.0 (37.6 to 40.2) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 14.8 (14.1 to 15.7) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 24930 (24670 to 25878) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 6.30 (5.69 to 9.20) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 2.75 (2.62 to 4.33) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | n/a | n/a | n/a | 4 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 3 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 300: shed 6.2%; handoff p99 23708 ms | | | |

## Schedules: 10,000 due at once and steady cron

Load unit: schedules due at once. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 50000 | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 2788 | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 393 | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 646 | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 5.39 | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 0.55 | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 15570 | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 0.72 | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 0.45 | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| never_started (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 1 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | held every step | | | |

## Event send that resumes N waiting runs

Load unit: waiting runs resumed by one event. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 16000 (8000 to 24000) | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 936 (876 to 996) | n/a | n/a | n/a |
| Resume (event send to next step start) p50 at common load (ms) | n/a | n/a | n/a | 105 (101 to 110) | n/a | n/a | n/a |
| Resume (event send to next step start) p99 at common load (ms) | n/a | n/a | n/a | 153 (151 to 156) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 8.56 (8.49 to 8.63) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 0.65 (0.64 to 0.65) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 108061 (31474 to 184648) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 3.82 (3.35 to 4.28) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 0.90 | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| never_resumed (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| parked (extra) | n/a | n/a | n/a | 100 | n/a | n/a | n/a |
| resolved (extra) | n/a | n/a | n/a | 100 | n/a | n/a | n/a |
| send_ms (extra) | n/a | n/a | n/a | 46.8 (45.7 to 48.0) | n/a | n/a | n/a |
| sends (extra) | n/a | n/a | n/a | 1 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 2, noisy (max load 8000 to 24000) | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | held every step | | | |

## Job chaining: a completed job triggers the next

Load unit: chains/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 600 (300 to 800) | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 1195 (586 to 1595) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 12.2 (10.6 to 15.4) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 37.3 (34.3 to 41.2) | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | 29.8 (13.5 to 47.2) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 30.4 (30.3 to 30.6) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 14.0 (13.6 to 14.5) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 18166 (18135 to 21555) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 7.93 (5.72 to 12.7) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 3.75 (2.60 to 5.37) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| chained_runs (extra) | n/a | n/a | n/a | 450 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 3, noisy (max load 300 to 800) | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 800: start p99 1213 ms; handoff p99 1234 ms | | | |

## Webhook deliveries: run completed to first attempt

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 600 | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 599 (599 to 599) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 16.1 (16.0 to 16.2) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 42.8 (42.3 to 43.4) | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | 82.7 (82.2 to 83.2) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 46.2 (46.2 to 46.2) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 19.0 (17.8 to 20.2) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 25434 (25434 to 25435) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 10.9 (10.3 to 11.4) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 5.25 (4.93 to 5.57) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| deliveries_missing (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 2 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 800: delivery p99 2806 ms | | | |

## API reads under load: run list, run detail, dashboard

Load unit: reads/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 1200 (800 to 1600) | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 1200 (800 to 1600) | n/a | n/a | n/a |
| Read (all routes) p50 at common load (ms) | n/a | n/a | n/a | 1.12 (0.66 to 1.57) | n/a | n/a | n/a |
| Read (all routes) p99 at common load (ms) | n/a | n/a | n/a | 10.5 (5.76 to 15.1) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 3.68 (3.68 to 3.68) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 2.55 (2.46 to 2.65) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 28.4 (24.6 to 32.3) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 1.72 (1.14 to 2.30) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 0.77 (0.48 to 1.06) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| seed_runs (extra) | n/a | n/a | n/a | 3000 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 2 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 3200: shed 8.4% | | | |

## Live updates: 1,000 SSE streams

Load unit: streams open together. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 8000 | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 143 (142 to 143) | n/a | n/a | n/a |
| Stream event (run ended to event received) p50 at common load (ms) | n/a | n/a | n/a | 25.5 (24.1 to 27.0) | n/a | n/a | n/a |
| Stream event (run ended to event received) p99 at common load (ms) | n/a | n/a | n/a | 40.2 (33.1 to 47.4) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 6.96 (6.92 to 6.99) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 3.68 (3.65 to 3.71) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 501 (370 to 631) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 1.27 (0.89 to 1.64) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 1.38 (0.93 to 1.82) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| open_retries (extra) | n/a | n/a | n/a | 1220 (844 to 1596) | n/a | n/a | n/a |
| open_secs (extra) | n/a | n/a | n/a | 2.64 (2.07 to 3.20) | n/a | n/a | n/a |
| server_rss_mb (extra) | n/a | n/a | n/a | 153 (152 to 154) | n/a | n/a | n/a |
| streams_open_before_run_ended (extra) | n/a | n/a | n/a | 1000 | n/a | n/a | n/a |
| streams_opened (extra) | n/a | n/a | n/a | 1000 | n/a | n/a | n/a |
| streams_with_terminal_event (extra) | n/a | n/a | n/a | 1000 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 2 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | held every step | | | |

## Live updates: 10,000 SSE streams

Load unit: streams open together. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 25000 | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 275 (275 to 276) | n/a | n/a | n/a |
| Stream event (run ended to event received) p50 at common load (ms) | n/a | n/a | n/a | 98.9 (60.6 to 137) | n/a | n/a | n/a |
| Stream event (run ended to event received) p99 at common load (ms) | n/a | n/a | n/a | 158 (150 to 167) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 4.41 (4.41 to 4.41) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 2.23 (2.23 to 2.24) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 61.5 (46.2 to 76.8) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 0.15 (0.14 to 0.15) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 0.42 (0.41 to 0.43) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| open_retries (extra) | n/a | n/a | n/a | 1172 (941 to 1403) | n/a | n/a | n/a |
| open_secs (extra) | n/a | n/a | n/a | 2.13 (2.12 to 2.15) | n/a | n/a | n/a |
| server_rss_mb (extra) | n/a | n/a | n/a | 696 (695 to 697) | n/a | n/a | n/a |
| streams_open_before_run_ended (extra) | n/a | n/a | n/a | 10000 | n/a | n/a | n/a |
| streams_opened (extra) | n/a | n/a | n/a | 10000 | n/a | n/a | n/a |
| streams_with_terminal_event (extra) | n/a | n/a | n/a | 10000 | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 2 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | held every step | | | |

## Multi-tenant: 10 projects with run limits

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | 800 | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | 798 (798 to 798) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | 14.4 (14.1 to 14.7) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | 38.2 (38.0 to 40.9) | n/a | n/a | n/a |
| Stage: trigger to queued (the request, until the run row exists) p50 at common load (ms) | n/a | n/a | n/a | 1.00 (0.97 to 1.07) | n/a | n/a | n/a |
| Stage: trigger to queued (the request, until the run row exists) p99 at common load (ms) | n/a | n/a | n/a | 1.74 (1.74 to 2.75) | n/a | n/a | n/a |
| Stage: queued to claimed (the wait for a claim) p50 at common load (ms) | n/a | n/a | n/a | 11.3 (10.9 to 11.3) | n/a | n/a | n/a |
| Stage: queued to claimed (the wait for a claim) p99 at common load (ms) | n/a | n/a | n/a | 34.6 (34.5 to 35.6) | n/a | n/a | n/a |
| Stage: claimed to endpoint (the dispatch to the customer) p50 at common load (ms) | n/a | n/a | n/a | 2.01 (1.96 to 2.20) | n/a | n/a | n/a |
| Stage: claimed to endpoint (the dispatch to the customer) p99 at common load (ms) | n/a | n/a | n/a | 4.22 (3.50 to 4.80) | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | 25.0 (24.9 to 25.3) | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | 11.0 (10.5 to 11.0) | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | 20369 (18866 to 170907) | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | 7.16 (6.78 to 10.1) | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | 3.63 (3.57 to 3.92) | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| never_started (extra) | n/a | n/a | n/a | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | n/a | n/a | n/a | 3.94 (3.72 to 5.19) | n/a | n/a | n/a |
| Rounds measured | n/a | n/a | n/a | 3 | | | |
| Verdict | | | | | n/a (not run) | n/a (not run) | n/a (not run) |
| First step that broke (load: reason) | not run | not run | not run | 1200: start p99 5871 ms | | | |

