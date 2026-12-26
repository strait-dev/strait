# Capacity matrix

Generated 2026-12-09T09:24:57Z on one box of 4 vCPU and 8 GB shared by the server, Postgres, Redis, the load generator and the customer endpoint. Read every figure as relative to the other columns, not as what a production node does.

Columns: **A** is master ac094a3c8, **B** is v2-before 950e5aa80, **C** is v2-evening f35d1942b, **D** is v2-final 731614ee2.

Objective for a rate area: p99 trigger to start under 1s, no errors, shed under 1%, every accepted unit finished.

Objective for a burst area: no errors, shed under 1%, the whole batch finished within its budget (30s unless the area says otherwise).

A verdict compares the maximum sustainable load of D with the other column: better above +10%, worse below -10%, and when the maximum is the same, by start p99 at the common load. A cell with a tripped endpoint circuit is invalid and is not compared.

Every cell is measured in rounds, each on a fresh database and server. A figure is the median of the rounds, with the lowest to the highest in brackets when they differ. A column is noisy when its rounds disagree by more than 2x in maximum load, or by more than 2x and 10 ms in the p99 of the latency the area is about; a verdict that reads a noisy column says so.

Postgres counted with pg_stat_statements.track=top, so statements are counted per client round trip and the statements a function runs inside one are not counted.

## Summary

| Area | Unit | A max | B max | C max | D max | D vs A | D vs B | D vs C |
|---|---|---:|---:|---:|---:|---|---|---|
| HTTP job runs, trigger to start to complete | triggers/s | 500 (150 to 500) noisy | 400 (50 to 400) noisy | 150 (100 to 200) | 500 (200 to 500) noisy | better (same maximum load, start p99 40 ms against 55 ms) noisy | better (holds 1.2x the load) noisy | better (holds 3.3x the load) noisy |
| Worker-mode runs over 100 gRPC streams | triggers/s | 100 (100 to 150) | 100 (100 to 150) noisy | 150 (100 to 150) | 200 (200 to 400) | better (holds 2x the load) | better (holds 2x the load) noisy | better (holds 1.3x the load) |
| Worker-mode runs over 1,000 gRPC streams | triggers/s | 150 (100 to 200) | 100 (100 to 150) | 150 (100 to 150) | 200 (150 to 400) noisy | better (holds 1.3x the load) noisy | better (holds 2x the load) noisy | better (holds 1.3x the load) noisy |
| Pipeline chain of 50 steps | chains/s | 4 (0 to 4) noisy | 0 (0 to 4) noisy | 0 (0 to 2) noisy | 8 noisy | better (holds 2x the load) noisy | better (holds 8 where the other column held no step) noisy | better (holds 8 where the other column held no step) noisy |
| Pipeline fan-out 1,000 wide | fan-outs started together | 2 (2 to 4) | 2 (1 to 3) noisy | 2 | 4 | better (holds 2x the load) | better (holds 2x the load) noisy | better (holds 2x the load) |
| Pipeline DAG: 5 levels with fan-in | runs/s | 0 | 0 | 10 | 40 | better (holds 40 where the other column held no step) | better (holds 40 where the other column held no step) | better (holds 4x the load) |
| Pipeline DAG: a diamond | runs/s | 25 (25 to 75) noisy | 25 noisy | 25 noisy | 75 (50 to 100) noisy | better (holds 3x the load) noisy | better (holds 3x the load) noisy | better (holds 3x the load) noisy |
| Schedules: 10,000 due at once and steady cron | schedules due at once | 0 | 4000 | 4000 | 10000 | better (holds 10000 where the other column held no step) | better (holds 2.5x the load) | better (holds 2.5x the load) |
| Event send that resumes N waiting runs | waiting runs resumed by one event | 1000 | 1000 | 0 | 1000 | better (same maximum load, resume p99 609 ms against 1206 ms) | better (same maximum load, resume p99 609 ms against 1180 ms) | better (holds 1000 where the other column held no step) |
| Job chaining: a completed job triggers the next | chains/s | 0 | 75 | 75 | 100 | better (holds 100 where the other column held no step) | better (holds 1.3x the load) | better (holds 1.3x the load) |
| Log drain deliveries | triggers/s | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | n/a (D not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) | n/a (D not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) | n/a (D not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) |
| Webhook deliveries: run completed to first attempt | triggers/s | 0 | 200 (200 to 300) | 200 (75 to 300) noisy | 200 (150 to 300) | better (holds 200 where the other column held no step) | worse (same maximum load, start p99 66 ms against 58 ms) | better (same maximum load, start p99 66 ms against 80 ms) noisy |
| API reads under load: run list, run detail, dashboard | reads/s | 0 noisy | 800 (800 to 1600) | 1600 (800 to 1600) | 800 | better (holds 800 where the other column held no step) noisy | better (same maximum load, read p99 13 ms against 18 ms) | worse (holds 0.5x the load) |
| Live updates: 1,000 SSE streams | streams open together | 1000 | 1000 | 1000 | 1000 | better (same maximum load, stream p99 54 ms against 66 ms) | worse (same maximum load, stream p99 54 ms against 20 ms) | better (same maximum load, stream p99 54 ms against 69 ms) |
| Live updates: 10,000 SSE streams | streams open together | 0 | 10000 | 10000 | 10000 | better (holds 10000 where the other column held no step) | better (same maximum load, stream p99 230 ms against 258 ms) | better (same maximum load, stream p99 230 ms against 383 ms) |
| Multi-tenant: 10 projects with run limits | triggers/s | 500 | 300 | 150 | 500 | better (same maximum load, start p99 47 ms against 54 ms) | better (holds 1.7x the load) | better (holds 3.3x the load) |

## Cost per unit at the common load

The first step of every ladder is the load all columns share. Statements are per unit of that step; CPU is Postgres CPU milliseconds per unit.

| Area | Statements A | Statements B | Statements C | Statements D | PG CPU ms A | PG CPU ms B | PG CPU ms C | PG CPU ms D |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| HTTP job runs, trigger to start to complete | 30.9 | 87.6 | 61.7 | 31.2 | 6.73 | 13.0 | 14.7 | 15.4 |
| Worker-mode runs over 100 gRPC streams | 47.8 | 101 | 69.6 | 36.5 | 12.2 | 19.9 | 14.1 | 10.8 |
| Worker-mode runs over 1,000 gRPC streams | 57.7 | 116 | 75.2 | 39.7 | 18.5 | 25.2 | 19.8 | 15.5 |
| Pipeline chain of 50 steps | 43.4 | 96.2 | 84.9 | 40.4 | 14.9 | 28.6 | 16.5 | 26.3 |
| Pipeline fan-out 1,000 wide | 34.9 | 60.4 | 63.9 | 7.32 | 9.71 | 14.3 | 14.3 | 5.50 |
| Pipeline DAG: 5 levels with fan-in | 39.2 | 77.2 | 80.2 | 32.3 | 10.3 | 16.8 | 16.2 | 12.7 |
| Pipeline DAG: a diamond | 47.3 | 101 | 91.6 | 51.5 | 13.3 | 20.8 | 23.5 | 25.9 |
| Schedules: 10,000 due at once and steady cron | 0.01 | 26.8 | 38.2 | 9.67 | 0.19 | 6.26 | 14.9 | 4.92 |
| Event send that resumes N waiting runs | 36.6 | 75.0 | 59.9 | 10.2 | 10.5 | 26.9 | 45.8 | 12.6 |
| Job chaining: a completed job triggers the next | 19.2 | 68.2 | 60.9 | 31.2 | 12.3 | 18.6 | 16.6 | 24.5 |
| Log drain deliveries | n/a | n/a | n/a | n/a | n/a | n/a | n/a | n/a |
| Webhook deliveries: run completed to first attempt | 37.0 | 103 | 83.0 | 51.1 | 17.9 | 21.5 | 30.8 | 38.0 |
| API reads under load: run list, run detail, dashboard | 7.12 | 3.40 | 4.01 | 3.94 | 205 | 2.43 | 2.65 | 2.37 |
| Live updates: 1,000 SSE streams | 4.61 | 6.60 | 8.80 | 8.09 | 4.37 | 2.83 | 2.83 | 2.33 |
| Live updates: 10,000 SSE streams | 2.36 | 2.62 | 4.66 | 4.59 | 1.78 | 0.59 | 0.64 | 0.87 |
| Multi-tenant: 10 projects with run limits | 30.5 | 87.6 | 61.8 | 30.6 | 4.78 | 14.3 | 11.9 | 12.6 |

## HTTP job runs, trigger to start to complete

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 500 (150 to 500) | 400 (50 to 400) | 150 (100 to 200) | 500 (200 to 500) | +0% | +25% | +233% |
| Units per second completed at that load | 467 (150 to 468) | 384 (47.1 to 399) | 148 (97.4 to 193) | 499 (199 to 499) | +7% | +30% | +237% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 28.9 (27.3 to 34.2) | 29.5 (28.7 to 32.7) | 31.0 (29.8 to 33.7) | 16.9 (12.9 to 16.9) | -42% | -43% | -46% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 55.4 (52.1 to 63.7) | 55.0 (53.4 to 61.1) | 62.1 (60.5 to 68.9) | 47.4 (40.1 to 47.5) | -14% | -14% | -24% |
| Stage: trigger to queued (the request, until the run row exists) p50 at common load (ms) | n/a | 1.13 (1.06 to 1.72) | 0.69 (0.67 to 0.93) | 0.72 (0.46 to 0.78) | n/a | -36% | +4% |
| Stage: trigger to queued (the request, until the run row exists) p99 at common load (ms) | n/a | 2.43 (1.87 to 4.60) | 2.19 (1.85 to 3.31) | 1.90 (1.04 to 2.10) | n/a | -22% | -13% |
| Stage: queued to claimed (the wait for a claim) p50 at common load (ms) | n/a | 24.3 (23.9 to 25.6) | 25.8 (25.0 to 27.0) | 12.2 (9.61 to 12.3) | n/a | -50% | -53% |
| Stage: queued to claimed (the wait for a claim) p99 at common load (ms) | n/a | 47.7 (46.5 to 51.3) | 53.7 (51.8 to 62.1) | 42.5 (36.4 to 43.1) | n/a | -11% | -21% |
| Stage: claimed to endpoint (the dispatch to the customer) p50 at common load (ms) | n/a | 3.72 (3.47 to 4.95) | 4.22 (3.82 to 5.40) | 3.44 (2.41 to 3.65) | n/a | -8% | -19% |
| Stage: claimed to endpoint (the dispatch to the customer) p99 at common load (ms) | n/a | 8.14 (6.13 to 10.1) | 9.66 (8.74 to 11.5) | 6.51 (5.47 to 7.97) | n/a | -20% | -33% |
| Statements per unit | 30.9 (30.9 to 30.9) | 87.6 (84.5 to 87.9) | 61.7 (61.7 to 61.9) | 31.2 (31.1 to 31.2) | +1% | -64% | -49% |
| Commits per unit | 11.8 (11.8 to 11.9) | 25.6 (25.6 to 26.2) | 24.2 (23.4 to 24.9) | 34.4 (34.0 to 34.9) | +191% | +34% | +42% |
| WAL bytes per unit | 15823 (9057 to 232230) | 20099 (20027 to 20119) | 18318 (17644 to 130518) | 18572 (18560 to 18969) | +17% | -8% | +1% |
| Postgres CPU ms per unit | 6.73 (5.83 to 12.5) | 13.0 (12.3 to 18.1) | 14.7 (11.2 to 15.9) | 15.4 (10.4 to 15.7) | +129% | +18% | +5% |
| Server CPU ms per unit | 2.70 (2.12 to 4.30) | 5.33 (5.05 to 7.37) | 5.10 (4.80 to 6.22) | 4.98 (3.23 to 5.02) | +85% | -7% | -2% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | 4.72 (3.86 to 9.74) | 6.03 (4.84 to 9.78) | 9.82 (7.68 to 11.2) | 7.76 (4.64 to 9.60) | +64% | +29% | -21% |
| Rounds measured | 3, noisy (max load 150 to 500) | 3, noisy (max load 50 to 400) | 3 | 3, noisy (max load 200 to 500) | | | |
| Verdict | | | | | better (same maximum load, start p99 40 ms against 55 ms) noisy | better (holds 1.2x the load) noisy | better (holds 3.3x the load) noisy |
| First step that broke (load: reason) | 800: shed 32.5% | 500: start p99 3190 ms | 200: start p99 7036 ms | 800: shed 40.2% | | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 200 (100 to 500) | 50 (50 to 100) | 50 (50 to 150) | 200 (200 to 500) | +0% | +300% | +300% |
| Units per second completed at that load | 188 (94.7 to 469) | 47.8 (47.3 to 94.2) | 49.8 (48.1 to 141) | 199 (196 to 500) | +6% | +317% | +300% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 38.0 (29.9 to 41.0) | 34.9 (32.3 to 59.9) | 60.3 (35.1 to 67.6) | 20.6 (18.4 to 29.1) | -46% | -41% | -66% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 76.3 (57.5 to 85.3) | 76.3 (59.1 to 156) | 171 (84.8 to 172) | 62.3 (53.9 to 73.6) | -18% | -18% | -64% |
| Stage: trigger to queued (the request, until the run row exists) p50 at common load (ms) | n/a | 2.00 (1.73 to 5.19) | 2.02 (1.06 to 2.11) | 1.05 (0.71 to 1.70) | n/a | -47% | -48% |
| Stage: trigger to queued (the request, until the run row exists) p99 at common load (ms) | n/a | 7.94 (4.99 to 26.0) | 9.07 (3.29 to 9.30) | 4.83 (4.32 to 7.99) | n/a | -39% | -47% |
| Stage: queued to claimed (the wait for a claim) p50 at common load (ms) | n/a | 26.6 (25.6 to 37.7) | 41.0 (27.7 to 47.1) | 13.8 (13.6 to 19.0) | n/a | -48% | -66% |
| Stage: queued to claimed (the wait for a claim) p99 at common load (ms) | n/a | 58.4 (49.3 to 103) | 103 (69.8 to 115) | 47.6 (45.3 to 51.8) | n/a | -18% | -54% |
| Stage: claimed to endpoint (the dispatch to the customer) p50 at common load (ms) | n/a | 5.68 (4.70 to 13.3) | 14.5 (5.89 to 17.3) | 4.87 (3.21 to 7.33) | n/a | -14% | -66% |
| Stage: claimed to endpoint (the dispatch to the customer) p99 at common load (ms) | n/a | 18.3 (8.49 to 56.9) | 61.3 (21.7 to 80.2) | 16.3 (12.4 to 25.4) | n/a | -11% | -73% |
| Statements per unit | 30.8 (30.5 to 30.9) | 81.3 (63.5 to 85.4) | 59.4 (58.9 to 61.8) | 31.0 (30.0 to 31.0) | +1% | -62% | -48% |
| Commits per unit | 11.6 (11.3 to 12.1) | 27.5 (22.9 to 28.4) | 22.2 (22.0 to 23.3) | 32.3 (31.5 to 34.2) | +178% | +17% | +45% |
| WAL bytes per unit | 9050 (9029 to 15716) | 19917 (19222 to 20092) | 17709 (17581 to 19636) | 19169 (18485 to 20514) | +112% | -4% | +8% |
| Postgres CPU ms per unit | 12.0 (6.37 to 15.3) | 21.3 (16.8 to 31.2) | 31.0 (17.1 to 34.1) | 20.5 (17.4 to 27.5) | +70% | -4% | -34% |
| Server CPU ms per unit | 4.98 (2.92 to 6.10) | 8.38 (7.38 to 12.3) | 11.2 (7.62 to 12.2) | 7.02 (5.53 to 9.13) | +41% | -16% | -37% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | 12.4 (5.27 to 21.9) | 19.0 (9.26 to 56.2) | 39.1 (16.3 to 50.6) | 18.7 (18.0 to 28.4) | +51% | -1% | -52% |
| Rounds measured | 3, noisy (max load 100 to 500) | 3, noisy (start p99 59.1 to 156 ms) | 3, noisy (max load 50 to 150; start p99 84.8 to 172 ms) | 3, noisy (max load 200 to 500) | | | |
| Verdict | | | | | same (same maximum load) noisy | better (holds 4x the load) noisy | better (holds 4x the load) noisy |
| First step that broke (load: reason) | 300: shed 2.5% | 100: shed 3.3%; start p99 1451 ms | 100: shed 4.2% | 300: shed 4.2%; start p99 2798 ms | | | |

## Worker-mode runs over 100 gRPC streams

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 100 (100 to 150) | 100 (100 to 150) | 150 (100 to 150) | 200 (200 to 400) | +100% | +100% | +33% |
| Units per second completed at that load | 95.0 (93.9 to 142) | 99.5 (94.0 to 142) | 146 (99.8 to 150) | 200 (199 to 399) | +110% | +100% | +36% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 34.8 (31.2 to 39.7) | 34.7 (34.0 to 35.6) | 33.1 (31.8 to 35.3) | 27.4 (27.2 to 33.5) | -21% | -21% | -17% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 70.1 (59.5 to 78.3) | 61.9 (60.2 to 205) | 63.2 (59.2 to 66.1) | 48.6 (48.4 to 57.2) | -31% | -22% | -23% |
| Statements per unit | 47.8 (47.5 to 48.0) | 101 (99.4 to 102) | 69.6 (69.3 to 69.7) | 36.5 (36.5 to 36.6) | -24% | -64% | -48% |
| Commits per unit | 21.3 (21.0 to 21.5) | 36.0 (33.4 to 36.3) | 28.5 (28.1 to 29.7) | 31.9 (31.8 to 32.0) | +50% | -11% | +12% |
| WAL bytes per unit | 15897 (15858 to 50898) | 26457 (26406 to 31781) | 20514 (20389 to 20893) | 20364 (20355 to 23309) | +28% | -23% | -1% |
| Postgres CPU ms per unit | 12.2 (9.49 to 14.7) | 19.9 (19.7 to 21.8) | 14.1 (12.8 to 16.1) | 10.8 (10.8 to 20.0) | -11% | -45% | -23% |
| Server CPU ms per unit | 4.78 (3.45 to 6.12) | 7.64 (7.33 to 8.17) | 5.35 (4.82 to 6.30) | 3.78 (3.75 to 6.87) | -21% | -50% | -29% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 (0 to 0.33) | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| connect_secs (extra) | 1.12 (1.11 to 1.24) | 0.22 (0.22 to 0.33) | 0.11 (0.09 to 0.13) | 0.13 (0.09 to 0.19) | -88% | -40% | +18% |
| streams (extra) | 100 | 100 | 100 | 100 | +0% | +0% | +0% |
| never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | 9.05 (6.22 to 10.9) | 12.6 (10.4 to 95.5) | 8.19 (5.83 to 11.3) | 5.78 (5.32 to 14.4) | -36% | -54% | -29% |
| Rounds measured | 3 | 3, noisy (start p99 60.2 to 205 ms) | 3 | 3 | | | |
| Verdict | | | | | better (holds 2x the load) | better (holds 2x the load) noisy | better (holds 1.3x the load) |
| First step that broke (load: reason) | 150: start p99 2260 ms | 150: start p99 1395 ms | 200: start p99 7837 ms | 300: start p99 4254 ms | | | |

## Worker-mode runs over 1,000 gRPC streams

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 150 (100 to 200) | 100 (100 to 150) | 150 (100 to 150) | 200 (150 to 400) | +33% | +100% | +33% |
| Units per second completed at that load | 139 (95.2 to 193) | 94.6 (94.1 to 141) | 146 (99.4 to 149) | 197 (149 to 397) | +42% | +109% | +35% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 38.3 (38.3 to 53.3) | 37.9 (35.0 to 46.8) | 37.5 (33.6 to 53.2) | 30.7 (29.7 to 39.7) | -20% | -19% | -18% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 78.3 (76.0 to 118) | 77.6 (73.2 to 93.1) | 76.4 (67.8 to 120) | 53.9 (53.4 to 75.9) | -31% | -31% | -29% |
| Statements per unit | 57.7 (56.5 to 57.8) | 116 (103 to 117) | 75.2 (74.0 to 75.4) | 39.7 (39.7 to 39.8) | -31% | -66% | -47% |
| Commits per unit | 33.0 (30.1 to 34.0) | 44.5 (44.4 to 46.4) | 34.3 (34.0 to 34.6) | 38.7 (37.4 to 39.7) | +17% | -13% | +13% |
| WAL bytes per unit | 20393 (19859 to 26732) | 31657 (30768 to 31758) | 23576 (23565 to 23579) | 24616 (24543 to 26411) | +21% | -22% | +4% |
| Postgres CPU ms per unit | 18.5 (14.8 to 21.4) | 25.2 (25.1 to 30.5) | 19.8 (16.1 to 27.9) | 15.5 (14.7 to 25.1) | -16% | -38% | -22% |
| Server CPU ms per unit | 8.45 (7.95 to 11.4) | 10.8 (9.68 to 12.0) | 7.90 (6.28 to 10.9) | 5.33 (5.13 to 8.60) | -37% | -50% | -32% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| connect_secs (extra) | 3.35 (2.78 to 5.17) | 1.90 (1.70 to 1.92) | 0.45 (0.34 to 0.55) | 0.39 (0.38 to 0.42) | -88% | -79% | -13% |
| streams (extra) | 1000 | 1000 | 1000 | 1000 | +0% | +0% | +0% |
| never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | 11.1 (8.26 to 28.3) | 15.0 (15.0 to 20.3) | 12.5 (8.55 to 28.4) | 8.40 (7.01 to 22.8) | -24% | -44% | -32% |
| Rounds measured | 3 | 3 | 3 | 3, noisy (max load 150 to 400) | | | |
| Verdict | | | | | better (holds 1.3x the load) noisy | better (holds 2x the load) noisy | better (holds 1.3x the load) noisy |
| First step that broke (load: reason) | 200: shed 3.5%; start p99 1492 ms | 150: start p99 4781 ms | 200: start p99 3599 ms | 300: start p99 1529 ms | | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 150 (100 to 200) | 150 (100 to 200) | 150 (150 to 200) | 200 (150 to 200) | +33% | +33% | +33% |
| Units per second completed at that load | 149 (96.3 to 194) | 141 (93.8 to 189) | 142 (142 to 195) | 198 (150 to 200) | +33% | +40% | +40% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 38.1 (34.2 to 41.8) | 34.4 (34.4 to 34.9) | 39.9 (36.8 to 42.7) | 32.4 (31.5 to 36.3) | -15% | -6% | -19% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 80.8 (73.3 to 85.8) | 70.8 (62.5 to 78.0) | 88.5 (77.0 to 91.1) | 56.9 (55.4 to 75.2) | -30% | -20% | -36% |
| Statements per unit | 57.1 (55.4 to 57.3) | 120 (120 to 121) | 75.0 (74.8 to 75.4) | 39.7 (39.6 to 39.8) | -30% | -67% | -47% |
| Commits per unit | 30.2 (29.9 to 32.0) | 47.5 (46.3 to 48.2) | 35.7 (35.5 to 38.1) | 37.0 (36.8 to 39.6) | +22% | -22% | +3% |
| WAL bytes per unit | 20057 (19028 to 20183) | 31309 (31305 to 31700) | 23754 (23446 to 26576) | 23529 (23472 to 23539) | +17% | -25% | -1% |
| Postgres CPU ms per unit | 15.5 (12.8 to 17.3) | 23.3 (21.4 to 23.4) | 20.5 (19.5 to 23.6) | 17.9 (15.7 to 21.6) | +16% | -23% | -13% |
| Server CPU ms per unit | 8.60 (7.07 to 9.12) | 9.87 (8.82 to 10.2) | 7.70 (7.65 to 9.32) | 6.47 (5.72 to 7.80) | -25% | -34% | -16% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| connect_secs (extra) | 4.48 (3.61 to 5.11) | 2.23 (1.84 to 2.45) | 0.74 (0.59 to 0.76) | 0.65 (0.41 to 0.99) | -86% | -71% | -13% |
| streams (extra) | 1000 | 1000 | 1000 | 1000 | +0% | +0% | +0% |
| never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | 13.9 (9.02 to 14.7) | 11.9 (8.92 to 12.7) | 15.5 (10.9 to 18.4) | 9.79 (9.63 to 20.1) | -29% | -18% | -37% |
| Rounds measured | 3 | 3 | 3 | 3 | | | |
| Verdict | | | | | better (holds 1.3x the load) | better (holds 1.3x the load) | better (holds 1.3x the load) |
| First step that broke (load: reason) | 200: start p99 1535 ms | 200: start p99 2142 ms | 200: shed 1.5%; start p99 2049 ms | 300: shed 1.6% | | | |

## Pipeline chain of 50 steps

Load unit: chains/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 4 (0 to 4) | 0 (0 to 4) | 0 (0 to 2) | 8 | +100% | n/a | n/a |
| Units per second completed at that load | 129 (0 to 136) | 0 (0 to 121) | 0 (0 to 69.8) | 358 (357 to 373) | +178% | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 66.2 (27.3 to 67.3) | 37.2 (26.4 to 40.9) | 33.6 (18.5 to 115) | 38.1 (20.8 to 66.7) | -42% | +2% | +13% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 177 (76.5 to 1030) | 149 (51.6 to 164) | 118 (52.9 to 133) | 73.8 (66.1 to 136) | -58% | -50% | -38% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 224 (223 to 254) | 1068 (228 to 1079) | 1075 (206 to 1082) | 65.5 (57.2 to 94.7) | -71% | -94% | -94% |
| Statements per unit | 43.4 (43.3 to 43.6) | 96.2 (95.8 to 98.9) | 84.9 (78.7 to 86.0) | 40.4 (35.8 to 40.7) | -7% | -58% | -52% |
| Commits per unit | 31.2 (30.9 to 31.5) | 45.0 (44.7 to 46.5) | 45.8 (42.7 to 47.1) | 39.3 (33.5 to 39.5) | +26% | -13% | -14% |
| WAL bytes per unit | 10764 (10719 to 10817) | 27575 (27307 to 30480) | 24309 (23656 to 29817) | 23779 (23696 to 25410) | +121% | -14% | -2% |
| Postgres CPU ms per unit | 14.9 (11.1 to 15.3) | 28.6 (21.2 to 32.0) | 16.5 (12.3 to 20.2) | 26.3 (16.5 to 43.2) | +76% | -8% | +60% |
| Server CPU ms per unit | 5.44 (3.92 to 5.70) | 10.2 (7.86 to 11.4) | 5.80 (4.38 to 7.12) | 7.78 (4.48 to 12.8) | +43% | -24% | +34% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | 0 | 0 (0 to 14) | 0 (0 to 18) | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | 50 | 50 | 50 | 50 | +0% | +0% | +0% |
| Rounds measured | 3, noisy (max load 0 to 4; start p99 76.5 to 1030 ms) | 3, noisy (max load 0 to 4; start p99 51.6 to 164 ms) | 3, noisy (max load 0 to 2; start p99 52.9 to 133 ms) | 3, noisy (start p99 66.1 to 136 ms) | | | |
| Verdict | | | | | better (holds 2x the load) noisy | better (holds 8 where the other column held no step) noisy | better (holds 8 where the other column held no step) noisy |
| First step that broke (load: reason) | 8: handoff p99 1252 ms | 0.5: handoff p99 1068 ms | 0.5: handoff p99 1082 ms | held every step | | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 0 (0 to 4) | 0 | 0 (0 to 0.50) | 8 | n/a | n/a | n/a |
| Units per second completed at that load | 0 (0 to 142) | 0 | 0 (0 to 18.5) | 344 (285 to 369) | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 35.4 (27.6 to 104) | 53.9 (40.4 to 80.2) | 54.4 (18.9 to 56.1) | 34.1 (19.4 to 48.2) | -4% | -37% | -37% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 132 (132 to 150) | 124 (89.9 to 127) | 115 (46.7 to 159) | 71.2 (23.0 to 105) | -46% | -43% | -38% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 1068 (225 to 1096) | 1017 (1009 to 1086) | 1064 (805 to 1084) | 59.9 (51.6 to 76.1) | -94% | -94% | -94% |
| Statements per unit | 43.4 (43.1 to 43.6) | 98.3 (97.5 to 98.5) | 88.3 (85.4 to 91.1) | 40.5 (29.9 to 40.6) | -7% | -59% | -54% |
| Commits per unit | 32.1 (31.6 to 32.1) | 45.8 (45.5 to 46.2) | 46.9 (45.5 to 49.2) | 38.9 (29.7 to 42.0) | +21% | -15% | -17% |
| WAL bytes per unit | 10796 (10743 to 36341) | 28022 (27470 to 28078) | 25434 (23951 to 26132) | 23765 (23280 to 25671) | +120% | -15% | -7% |
| Postgres CPU ms per unit | 12.3 (10.8 to 12.8) | 24.2 (20.8 to 27.0) | 24.3 (16.0 to 43.6) | 21.5 (11.7 to 32.4) | +74% | -11% | -11% |
| Server CPU ms per unit | 4.18 (3.84 to 4.82) | 8.80 (7.60 to 9.56) | 8.28 (5.62 to 15.6) | 6.28 (3.06 to 9.26) | +50% | -29% | -24% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | 0 (0 to 16) | 0 (0 to 2) | 0 | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | 50 | 50 | 50 | 50 | +0% | +0% | +0% |
| Rounds measured | 3, noisy (max load 0 to 4) | 3 | 3, noisy (max load 0 to 0.50; start p99 46.7 to 159 ms) | 3, noisy (start p99 23.0 to 105 ms) | | | |
| Verdict | | | | | better (holds 8 where the other column held no step) noisy | better (holds 8 where the other column held no step) noisy | better (holds 8 where the other column held no step) noisy |
| First step that broke (load: reason) | 0.5: handoff p99 1096 ms | 0.5: 2 of 500 units unfinished; handoff p99 1017 ms | 0.5: handoff p99 1084 ms | held every step | | | |

## Pipeline fan-out 1,000 wide

Load unit: fan-outs started together. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 2 (2 to 4) | 2 (1 to 3) | 2 | 4 | +100% | +100% | +100% |
| Units per second completed at that load | 130 (110 to 146) | 104 (87.0 to 104) | 102 (88.5 to 108) | 484 (343 to 499) | +274% | +368% | +373% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 197 (161 to 213) | 256 (176 to 325) | 279 (202 to 322) | 246 (200 to 276) | +25% | -4% | -12% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 197 (161 to 213) | 256 (176 to 325) | 279 (202 to 322) | 246 (200 to 276) | +25% | -4% | -12% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 7632 (5461 to 9271) | 8496 (6182 to 11011) | 9277 (7757 to 10122) | 2614 (1904 to 2732) | -66% | -69% | -72% |
| Statements per unit | 34.9 (34.9 to 35.5) | 60.4 (59.9 to 61.8) | 63.9 (63.2 to 64.7) | 7.32 (6.93 to 7.35) | -79% | -88% | -89% |
| Commits per unit | 22.0 (21.2 to 23.6) | 29.4 (25.8 to 30.2) | 29.8 (29.8 to 31.2) | 2.99 (2.36 to 3.23) | -86% | -90% | -90% |
| WAL bytes per unit | 20090 (20026 to 20301) | 31518 (31332 to 35048) | 30168 (29857 to 30246) | 21224 (21173 to 21234) | +6% | -33% | -30% |
| Postgres CPU ms per unit | 9.71 (7.09 to 11.4) | 14.3 (9.00 to 17.0) | 14.3 (11.5 to 15.6) | 5.50 (3.95 to 6.10) | -43% | -61% | -62% |
| Server CPU ms per unit | 8.07 (5.75 to 9.38) | 8.58 (6.44 to 10.8) | 9.87 (8.21 to 10.5) | 2.01 (1.40 to 2.16) | -75% | -77% | -80% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | 1000 | 1000 | 1000 | 1000 | +0% | +0% | +0% |
| Rounds measured | 3 | 3, noisy (max load 1 to 3) | 3 | 3 | | | |
| Verdict | | | | | better (holds 2x the load) | better (holds 2x the load) noisy | better (holds 2x the load) |
| First step that broke (load: reason) | 3: 168 of 3000 units unfinished; took 31 s of a 30 s budget | 3: 120 of 3000 units unfinished; took 32 s of a 30 s budget | 3: 160 of 3000 units unfinished; took 32 s of a 30 s budget | held every step | | | |

## Pipeline DAG: 5 levels with fan-in

Load unit: runs/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 0 | 10 | 40 | n/a | n/a | +300% |
| Units per second completed at that load | 0 | 0 | 91.6 | 435 | n/a | n/a | +375% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 18.2 | 21.6 | 17.1 | 13.6 | -25% | -37% | -21% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 515 | 36.5 | 23.4 | 25.1 | -95% | -31% | +8% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 1092 | 1099 | 996 | 65.0 | -94% | -94% | -93% |
| Statements per unit | 39.2 | 77.2 | 80.2 | 32.3 | -18% | -58% | -60% |
| Commits per unit | 25.5 | 33.0 | 38.0 | 27.7 | +9% | -16% | -27% |
| WAL bytes per unit | 32866 | 25494 | 24108 | 23129 | -30% | -9% | -4% |
| Postgres CPU ms per unit | 10.3 | 16.8 | 16.2 | 12.7 | +24% | -24% | -22% |
| Server CPU ms per unit | 3.86 | 5.87 | 5.49 | 3.90 | +1% | -34% | -29% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | 11 | 11 | 11 | 11 | +0% | +0% | +0% |
| Rounds measured | 1 | 1 | 1 | 1 | | | |
| Verdict | | | | | better (holds 40 where the other column held no step) | better (holds 40 where the other column held no step) | better (holds 4x the load) |
| First step that broke (load: reason) | 2: handoff p99 1092 ms | 2: handoff p99 1099 ms | 20: handoff p99 1164 ms | 80: errors 2.50%; start p99 2258 ms; handoff p99 7679 ms | | | |

## Pipeline DAG: a diamond

Load unit: runs/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 25 (25 to 75) | 25 | 25 | 75 (50 to 100) | +200% | +200% | +200% |
| Units per second completed at that load | 96.8 (94.6 to 286) | 94.8 (88.1 to 98.7) | 97.5 (96.1 to 97.6) | 296 (193 to 380) | +206% | +212% | +204% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 19.5 (13.6 to 21.8) | 16.4 (14.4 to 19.4) | 20.0 (19.0 to 20.6) | 17.4 (15.4 to 33.2) | -11% | +6% | -13% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 251 (213 to 255) | 35.7 (24.7 to 221) | 216 (44.0 to 220) | 55.2 (21.5 to 92.3) | -78% | +55% | -74% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 438 (220 to 543) | 265 (205 to 874) | 397 (277 to 491) | 60.7 (59.4 to 85.3) | -86% | -77% | -85% |
| Statements per unit | 47.3 (45.4 to 48.6) | 101 (98.5 to 106) | 91.6 (84.7 to 94.2) | 51.5 (51.1 to 52.5) | +9% | -49% | -44% |
| Commits per unit | 27.6 (27.5 to 31.2) | 43.0 (41.6 to 43.3) | 43.8 (41.3 to 44.0) | 41.1 (40.8 to 42.3) | +49% | -4% | -6% |
| WAL bytes per unit | 11835 (11568 to 11940) | 28684 (27676 to 36924) | 25770 (25275 to 26172) | 25911 (25698 to 33495) | +119% | -10% | +1% |
| Postgres CPU ms per unit | 13.3 (11.2 to 15.2) | 20.8 (20.2 to 22.3) | 23.5 (20.3 to 24.8) | 25.9 (24.6 to 39.1) | +95% | +24% | +10% |
| Server CPU ms per unit | 5.96 (4.21 to 6.17) | 7.46 (6.83 to 8.17) | 8.79 (7.50 to 9.08) | 8.42 (7.79 to 15.9) | +41% | +13% | -4% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | 4 | 4 | 4 | 4 | +0% | +0% | +0% |
| Rounds measured | 3, noisy (max load 25 to 75) | 3, noisy (start p99 24.7 to 221 ms) | 3, noisy (start p99 44.0 to 220 ms) | 3, noisy (start p99 21.5 to 92.3 ms) | | | |
| Verdict | | | | | better (holds 3x the load) noisy | better (holds 3x the load) noisy | better (holds 3x the load) noisy |
| First step that broke (load: reason) | 50: handoff p99 3932 ms | 50: handoff p99 5589 ms | 50: handoff p99 8976 ms | 100: shed 2.6% | | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 50 (50 to 75) | 25 (0 to 25) | 25 (10 to 25) | 75 (50 to 100) | +50% | +200% | +200% |
| Units per second completed at that load | 191 (187 to 268) | 95.8 (0 to 97.6) | 97.2 (39.3 to 97.3) | 298 (198 to 360) | +56% | +211% | +207% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 17.4 (15.6 to 17.4) | 21.1 (18.9 to 21.2) | 19.1 (14.0 to 23.7) | 14.1 (13.7 to 23.0) | -19% | -33% | -26% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 218 (215 to 998) | 53.3 (40.5 to 985) | 47.6 (21.3 to 229) | 38.7 (22.9 to 48.9) | -82% | -27% | -19% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 964 (534 to 997) | 257 (213 to 1001) | 513 (369 to 869) | 63.3 (61.6 to 73.5) | -93% | -75% | -88% |
| Statements per unit | 47.1 (46.3 to 47.6) | 100 (98.7 to 103) | 89.8 (84.6 to 90.0) | 51.3 (50.4 to 52.2) | +9% | -49% | -43% |
| Commits per unit | 28.6 (28.6 to 30.3) | 42.5 (38.5 to 45.1) | 43.4 (40.9 to 43.9) | 41.6 (41.3 to 42.0) | +45% | -2% | -4% |
| WAL bytes per unit | 11853 (11585 to 22218) | 27981 (27813 to 106495) | 25687 (25388 to 25730) | 25699 (25644 to 25741) | +117% | -8% | +0% |
| Postgres CPU ms per unit | 13.1 (10.4 to 15.1) | 24.5 (24.1 to 25.4) | 23.6 (16.3 to 24.3) | 22.2 (20.7 to 33.2) | +70% | -10% | -6% |
| Server CPU ms per unit | 5.17 (4 to 5.42) | 9.00 (8.46 to 9.33) | 8.25 (5.54 to 8.50) | 7.29 (6.38 to 11.2) | +41% | -19% | -12% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| steps_per_run (extra) | 4 | 4 | 4 | 4 | +0% | +0% | +0% |
| Rounds measured | 3, noisy (start p99 215 to 998 ms) | 3, noisy (max load 0 to 25; start p99 40.5 to 985 ms) | 3, noisy (max load 10 to 25; start p99 21.3 to 229 ms) | 3, noisy (start p99 22.9 to 48.9 ms) | | | |
| Verdict | | | | | better (holds 1.5x the load) noisy | better (holds 3x the load) noisy | better (holds 3x the load) noisy |
| First step that broke (load: reason) | 75: handoff p99 1902 ms | 50: shed 9.8%; start p99 2369 ms; handoff p99 9963 ms | 50: handoff p99 1651 ms | 100: shed 4.2%; handoff p99 1009 ms | | | |

## Schedules: 10,000 due at once and steady cron

Load unit: schedules due at once. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 4000 | 4000 | 10000 | n/a | +150% | +150% |
| Units per second completed at that load | 0 | 267 | 281 | 439 | n/a | +65% | +56% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | 2244 | 5579 | 1776 | n/a | -21% | -68% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | 3309 | 8686 | 2649 | n/a | -20% | -70% |
| Statements per unit | 0.01 | 26.8 | 38.2 | 9.67 | +114200% | -64% | -75% |
| Commits per unit | 0.01 | 9.25 | 12.3 | 4.78 | +36465% | -48% | -61% |
| WAL bytes per unit | 18.5 | 17501 | 16935 | 16485 | +88954% | -6% | -3% |
| Postgres CPU ms per unit | 0.19 | 6.26 | 14.9 | 4.92 | +2472% | -21% | -67% |
| Server CPU ms per unit | 0.39 | 2.17 | 3.94 | 1.81 | +361% | -17% | -54% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| never_started (extra) | 1000 | 0 | 0 | 0 | -100% | n/a | n/a |
| Rounds measured | 1 | 1 | 1 | 1 | | | |
| Verdict | | | | | better (holds 10000 where the other column held no step) | better (holds 2.5x the load) | better (holds 2.5x the load) |
| First step that broke (load: reason) | 1000: 1300 of 1300 units unfinished | 10000: took 33 s of a 30 s budget | 10000: took 32 s of a 30 s budget | held every step | | | |

## Event send that resumes N waiting runs

Load unit: waiting runs resumed by one event. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 1000 | 1000 | 0 | 1000 | +0% | +0% | n/a |
| Units per second completed at that load | 153 (144 to 195) | 93.0 (92.4 to 103) | 0 | 279 (271 to 293) | +83% | +200% | n/a |
| Resume (event send to next step start) p50 at common load (ms) | 390 (338 to 402) | 826 (604 to 839) | n/a | 437 (321 to 559) | +12% | -47% | n/a |
| Resume (event send to next step start) p99 at common load (ms) | 1206 (1189 to 1303) | 1180 (1054 to 1821) | n/a | 609 (442 to 721) | -49% | -48% | n/a |
| Statements per unit | 36.6 (31.9 to 38.4) | 75.0 (73.4 to 75.2) | 59.9 (59.4 to 59.9) | 10.2 (9.97 to 10.6) | -72% | -86% | -83% |
| Commits per unit | 8.80 (7.40 to 10.2) | 13.4 (10.8 to 17.0) | 42.2 (41.0 to 42.4) | 2.85 (2.64 to 3.18) | -68% | -79% | -93% |
| WAL bytes per unit | 10378 (10097 to 10584) | 25578 (25550 to 26028) | 6016 (5985 to 6284) | 31918 (31854 to 37961) | +208% | +25% | +431% |
| Postgres CPU ms per unit | 10.5 (10.2 to 11.7) | 26.9 (20.3 to 30.2) | 45.8 (40.0 to 53.8) | 12.6 (9.41 to 14.0) | +20% | -53% | -72% |
| Server CPU ms per unit | 2.80 (2.60 to 3.10) | 6.70 (4.70 to 7.60) | 19 (16.9 to 34.2) | 2.70 (2 to 3.80) | -4% | -60% | -86% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| never_resumed (extra) | 0 | 0 | 100 | 0 | n/a | n/a | -100% |
| parked (extra) | 100 | 100 | 100 | 100 | +0% | +0% | +0% |
| resolved (extra) | 100 | 100 | 0 | 100 | +0% | +0% | n/a |
| send_ms (extra) | 571 (542 to 637) | 1161 (870 to 1298) | 30011 (30006 to 30017) | 222 (166 to 305) | -61% | -81% | -99% |
| Rounds measured | 3 | 3 | 3 | 3 | | | |
| Verdict | | | | | better (same maximum load, resume p99 609 ms against 1206 ms) | better (same maximum load, resume p99 609 ms against 1180 ms) | better (holds 1000 where the other column held no step) |
| First step that broke (load: reason) | 2000: 1000 of 2000 units unfinished | 2000: 1000 of 2000 units unfinished | 100: 100 of 100 units unfinished | 2000: 1000 of 2000 units unfinished | | | |

## Job chaining: a completed job triggers the next

Load unit: chains/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 75 | 75 | 100 | n/a | +33% | +33% |
| Units per second completed at that load | 0 | 148 | 131 | 197 | n/a | +33% | +51% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 49.2 | 44.5 | 35.8 | 32.3 | -34% | -27% | -10% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 81.8 | 69.3 | 67.6 | 73.7 | -10% | +6% | +9% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | 665 | 781 | 125 | n/a | -81% | -84% |
| Statements per unit | 19.2 | 68.2 | 60.9 | 31.2 | +63% | -54% | -49% |
| Commits per unit | 9.56 | 22.8 | 26.2 | 31.9 | +234% | +40% | +22% |
| WAL bytes per unit | 8246 | 19053 | 17876 | 18296 | +122% | -4% | +2% |
| Postgres CPU ms per unit | 12.3 | 18.6 | 16.6 | 24.5 | +99% | +32% | +48% |
| Server CPU ms per unit | 5.13 | 7 | 6.15 | 8.32 | +62% | +19% | +35% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| chained_runs (extra) | 0 | 450 | 450 | 450 | n/a | +0% | +0% |
| Rounds measured | 1 | 1 | 1 | 1 | | | |
| Verdict | | | | | better (holds 100 where the other column held no step) | better (holds 1.3x the load) | better (holds 1.3x the load) |
| First step that broke (load: reason) | 25: 300 of 600 units unfinished | 100: start p99 2999 ms; handoff p99 3012 ms | 100: start p99 2843 ms; handoff p99 2856 ms | 150: start p99 3739 ms; handoff p99 3751 ms | | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 200 | 200 | 100 | n/a | -50% | -50% |
| Units per second completed at that load | 0 | 377 | 364 | 199 | n/a | -47% | -45% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 38.1 | 39.0 | 25.9 | 19.4 | -49% | -50% | -25% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 88.3 | 57.4 | 62.7 | 50.6 | -43% | -12% | -19% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | 787 | 128 | 64.5 | n/a | -92% | -50% |
| Statements per unit | 19.2 | 69.0 | 60.5 | 33.0 | +72% | -52% | -45% |
| Commits per unit | 9.58 | 22.8 | 23.3 | 37.0 | +286% | +63% | +59% |
| WAL bytes per unit | 8135 | 19371 | 20146 | 18698 | +130% | -3% | -7% |
| Postgres CPU ms per unit | 5.84 | 12.1 | 12.3 | 18.0 | +209% | +50% | +47% |
| Server CPU ms per unit | 1.97 | 4.58 | 4.07 | 5.30 | +169% | +16% | +30% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| chained_runs (extra) | 0 | 450 | 450 | 450 | n/a | +0% | +0% |
| Rounds measured | 1 | 1 | 1 | 1 | | | |
| Verdict | | | | | better (holds 100 where the other column held no step) | worse (holds 0.5x the load) | worse (holds 0.5x the load) |
| First step that broke (load: reason) | 25: 300 of 600 units unfinished | 300: shed 2.5%; start p99 5581 ms; handoff p99 5568 ms | 300: start p99 2870 ms; handoff p99 2817 ms | 150: shed 1.7% | | | |

## Log drain deliveries

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Rounds measured | 0 | 0 | 0 | 0 | | | |
| Verdict | | | | | n/a (D not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) | n/a (D not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) | n/a (D not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) |
| First step that broke (load: reason) | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | | | |

## Webhook deliveries: run completed to first attempt

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 200 (200 to 300) | 200 (75 to 300) | 200 (150 to 300) | n/a | +0% | +0% |
| Units per second completed at that load | 0 | 199 (192 to 281) | 190 (72.6 to 299) | 200 (150 to 300) | n/a | +1% | +5% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 48.0 (45.1 to 52.6) | 24.8 (18.3 to 28.7) | 48.5 (41.0 to 52.6) | 26.7 (17.6 to 38.5) | -45% | +8% | -45% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 97.5 (66.5 to 100) | 56.7 (51.1 to 58.0) | 89.0 (80.4 to 98.3) | 66.0 (49.0 to 86.7) | -32% | +16% | -26% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | 6503 (6440 to 6625) | 23.2 (16.7 to 23.2) | 54.4 (29.7 to 56.2) | 69.7 (46.4 to 95.5) | -99% | +201% | +28% |
| Statements per unit | 37.0 (37.0 to 37.1) | 103 (103 to 103) | 83.0 (81.2 to 83.4) | 51.1 (50.5 to 51.6) | +38% | -50% | -38% |
| Commits per unit | 17.8 (17.7 to 17.9) | 33.6 (32.6 to 34.6) | 31.6 (31.2 to 31.9) | 47.1 (42.9 to 48.0) | +164% | +40% | +49% |
| WAL bytes per unit | 61274 (15605 to 191254) | 26247 (26172 to 26248) | 34085 (24271 to 122171) | 34678 (25219 to 178375) | -43% | +32% | +2% |
| Postgres CPU ms per unit | 17.9 (9.63 to 22.2) | 21.5 (16.5 to 25.1) | 30.8 (16.6 to 38.9) | 38.0 (18.6 to 49.1) | +113% | +77% | +24% |
| Server CPU ms per unit | 4.83 (2.77 to 7.73) | 8.83 (6.53 to 10.7) | 13.1 (5.77 to 13.7) | 12.1 (5.03 to 17.7) | +151% | +37% | -8% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 (0 to 0.33) | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| deliveries_missing (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Rounds measured | 3 | 3 | 3, noisy (max load 75 to 300) | 3 | | | |
| Verdict | | | | | better (holds 200 where the other column held no step) | worse (same maximum load, start p99 66 ms against 58 ms) | better (same maximum load, start p99 66 ms against 80 ms) noisy |
| First step that broke (load: reason) | 25: delivery p99 6440 ms | 300: shed 7.1%; start p99 4999 ms | 300: start p99 4453 ms | 300: shed 1.6% | | | |

## API reads under load: run list, run detail, dashboard

Load unit: reads/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 800 (800 to 1600) | 1600 (800 to 1600) | 800 | n/a | +0% | -50% |
| Units per second completed at that load | 0 | 800 (800 to 1600) | 1600 (800 to 1600) | 800 | n/a | +0% | -50% |
| Read (all routes) p50 at common load (ms) | 69.6 (48.9 to 77.1) | 1.77 (1.12 to 2.81) | 1.73 (1.29 to 2.46) | 1.59 (1.36 to 2.27) | -98% | -10% | -8% |
| Read (all routes) p99 at common load (ms) | 9293 (4352 to 10694) | 10.7 (8.44 to 17.9) | 15.1 (9.47 to 19.4) | 12.7 (10.9 to 19.4) | -100% | +20% | -16% |
| Statements per unit | 7.12 (5.36 to 7.29) | 3.40 (3.40 to 3.41) | 4.01 (4.00 to 4.02) | 3.94 (3.59 to 3.94) | -45% | +16% | -2% |
| Commits per unit | 3.94 (2.20 to 4.27) | 2.48 (2.41 to 2.89) | 5.56 (5.44 to 6.17) | 6.88 (6.77 to 7.34) | +75% | +178% | +24% |
| WAL bytes per unit | 140 (101 to 1074) | 29.6 (28.3 to 32.5) | 57.5 (27.5 to 347) | 57.5 (51.9 to 4293) | -59% | +94% | -0% |
| Postgres CPU ms per unit | 205 (76.0 to 229) | 2.43 (1.86 to 3.53) | 2.65 (2.06 to 3.39) | 2.37 (2.08 to 3.42) | -99% | -2% | -10% |
| Server CPU ms per unit | 1.78 (1.65 to 2.81) | 1.07 (0.82 to 1.92) | 1.24 (0.91 to 1.55) | 1.11 (0.97 to 1.64) | -38% | +3% | -11% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 71.8 (43.8 to 74.5) | 0 | 0 | 0 | -100% | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| seed_runs (extra) | 3000 (2939 to 3000) | 2992 (2990 to 2996) | 3000 (2980 to 3000) | 2964 (2959 to 3000) | -1% | -1% | -1% |
| Rounds measured | 3, noisy (read p99 4352 to 10694 ms) | 3 | 3 | 3 | | | |
| Verdict | | | | | better (holds 800 where the other column held no step) noisy | better (same maximum load, read p99 13 ms against 18 ms) | worse (holds 0.5x the load) |
| First step that broke (load: reason) | 100: shed 71.8%; read p99 9293 ms | 1600: shed 4.4% | held every step | 1600: shed 2.1% | | | |

## Live updates: 1,000 SSE streams

Load unit: streams open together. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 1000 | 1000 | 1000 | 1000 | +0% | +0% | +0% |
| Units per second completed at that load | 23.3 | 23.7 | 23.4 | 23.7 | +2% | +0% | +1% |
| Stream event (run ended to event received) p50 at common load (ms) | 33.9 | 12.7 | 56.7 | 34.6 | +2% | +172% | -39% |
| Stream event (run ended to event received) p99 at common load (ms) | 65.8 | 20.0 | 69.4 | 54.0 | -18% | +170% | -22% |
| Statements per unit | 4.61 | 6.60 | 8.80 | 8.09 | +75% | +23% | -8% |
| Commits per unit | 4.65 | 5.12 | 5.37 | 5.08 | +9% | -1% | -5% |
| WAL bytes per unit | 519 | 712 | 765 | 367 | -29% | -48% | -52% |
| Postgres CPU ms per unit | 4.37 | 2.83 | 2.83 | 2.33 | -47% | -17% | -17% |
| Server CPU ms per unit | 2.46 | 1.87 | 1.46 | 1.40 | -43% | -25% | -4% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| open_retries (extra) | 1634 | 983 | 802 | 1098 | -33% | +12% | +37% |
| open_secs (extra) | 4.32 | 3.29 | 2.10 | 2.14 | -50% | -35% | +2% |
| server_rss_mb (extra) | 187 | 156 | 151 | 148 | -21% | -5% | -2% |
| streams_open_before_run_ended (extra) | 1000 | 1000 | 1000 | 1000 | +0% | +0% | +0% |
| streams_opened (extra) | 1000 | 1000 | 1000 | 1000 | +0% | +0% | +0% |
| streams_with_terminal_event (extra) | 1000 | 1000 | 1000 | 1000 | +0% | +0% | +0% |
| Rounds measured | 1 | 1 | 1 | 1 | | | |
| Verdict | | | | | better (same maximum load, stream p99 54 ms against 66 ms) | worse (same maximum load, stream p99 54 ms against 20 ms) | better (same maximum load, stream p99 54 ms against 69 ms) |
| First step that broke (load: reason) | held every step | held every step | held every step | held every step | | | |

## Live updates: 10,000 SSE streams

Load unit: streams open together. Kind: burst.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 10000 | 10000 | 10000 | n/a | +0% | +0% |
| Units per second completed at that load | 0 | 165 | 165 | 165 | n/a | -0% | +0% |
| Stream event (run ended to event received) p50 at common load (ms) | 225 | 77.8 | 152 | 113 | -50% | +45% | -26% |
| Stream event (run ended to event received) p99 at common load (ms) | 497 | 258 | 383 | 230 | -54% | -11% | -40% |
| Statements per unit | 2.36 | 2.62 | 4.66 | 4.59 | +94% | +75% | -1% |
| Commits per unit | 2.37 | 2.44 | 2.47 | 2.43 | +3% | -0% | -1% |
| WAL bytes per unit | 356 | 53.6 | 76.0 | 81.3 | -77% | +52% | +7% |
| Postgres CPU ms per unit | 1.78 | 0.59 | 0.64 | 0.87 | -51% | +48% | +35% |
| Server CPU ms per unit | 2.51 | 1.00 | 1.05 | 1.69 | -33% | +69% | +60% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| open_retries (extra) | 42206 | 12779 | 10605 | 26863 | -36% | +110% | +153% |
| open_secs (extra) | 14.1 | 6.41 | 5.42 | 9.49 | -33% | +48% | +75% |
| server_rss_mb (extra) | 1265 | 805 | 765 | 805 | -36% | +0% | +5% |
| streams_open_before_run_ended (extra) | 10000 | 10000 | 10000 | 10000 | +0% | +0% | +0% |
| streams_opened (extra) | 10000 | 10000 | 10000 | 10000 | +0% | +0% | +0% |
| streams_with_terminal_event (extra) | 9969 | 10000 | 10000 | 10000 | +0% | +0% | +0% |
| Rounds measured | 1 | 1 | 1 | 1 | | | |
| Verdict | | | | | better (holds 10000 where the other column held no step) | better (same maximum load, stream p99 230 ms against 258 ms) | better (same maximum load, stream p99 230 ms against 383 ms) |
| First step that broke (load: reason) | 10000: 31 of 10000 units unfinished | held every step | held every step | held every step | | | |

## Multi-tenant: 10 projects with run limits

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 500 | 300 | 150 | 500 | +0% | +67% | +233% |
| Units per second completed at that load | 466 | 297 | 146 | 499 | +7% | +68% | +242% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 27.6 | 29.6 | 29.8 | 18.2 | -34% | -38% | -39% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 54.0 | 53.6 | 57.7 | 46.6 | -14% | -13% | -19% |
| Stage: trigger to queued (the request, until the run row exists) p50 at common load (ms) | n/a | 1.26 | 0.62 | 0.64 | n/a | -49% | +4% |
| Stage: trigger to queued (the request, until the run row exists) p99 at common load (ms) | n/a | 2.52 | 1.21 | 1.71 | n/a | -32% | +41% |
| Stage: queued to claimed (the wait for a claim) p50 at common load (ms) | n/a | 24.5 | 25.1 | 14.2 | n/a | -42% | -43% |
| Stage: queued to claimed (the wait for a claim) p99 at common load (ms) | n/a | 47.2 | 52.0 | 42.1 | n/a | -11% | -19% |
| Stage: claimed to endpoint (the dispatch to the customer) p50 at common load (ms) | n/a | 3.96 | 4.02 | 3.16 | n/a | -20% | -21% |
| Stage: claimed to endpoint (the dispatch to the customer) p99 at common load (ms) | n/a | 6.35 | 9.04 | 5.32 | n/a | -16% | -41% |
| Statements per unit | 30.5 | 87.6 | 61.8 | 30.6 | +0% | -65% | -51% |
| Commits per unit | 10.8 | 28.7 | 23.1 | 34.0 | +215% | +18% | +47% |
| WAL bytes per unit | 9038 | 21577 | 19242 | 21387 | +137% | -1% | +11% |
| Postgres CPU ms per unit | 4.78 | 14.3 | 11.9 | 12.6 | +164% | -12% | +6% |
| Server CPU ms per unit | 2.35 | 5.75 | 4.67 | 4.28 | +82% | -26% | -8% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | 5.23 | 5.79 | 5.62 | 6.29 | +20% | +9% | +12% |
| Rounds measured | 1 | 1 | 1 | 1 | | | |
| Verdict | | | | | better (same maximum load, start p99 47 ms against 54 ms) | better (holds 1.7x the load) | better (holds 3.3x the load) |
| First step that broke (load: reason) | 800: shed 4.1%; 785 of 9208 units unfinished; start p99 1895 ms | 500: shed 7.4%; start p99 6536 ms | 200: start p99 1918 ms | 800: start p99 2343 ms | | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | D | D vs A | D vs B | D vs C |
|---|---:|---:|---:|---:|---:|---:|---:|
| Max sustainable load | 300 | 200 | 100 | 500 | +67% | +150% | +400% |
| Units per second completed at that load | 292 | 193 | 93.8 | 497 | +70% | +158% | +430% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 30.4 | 39.3 | 31.3 | 18.4 | -39% | -53% | -41% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 58.6 | 129 | 60.7 | 47.8 | -18% | -63% | -21% |
| Stage: trigger to queued (the request, until the run row exists) p50 at common load (ms) | n/a | 2.13 | 0.71 | 0.72 | n/a | -66% | +1% |
| Stage: trigger to queued (the request, until the run row exists) p99 at common load (ms) | n/a | 18.9 | 2.10 | 2.00 | n/a | -89% | -5% |
| Stage: queued to claimed (the wait for a claim) p50 at common load (ms) | n/a | 27.6 | 25.8 | 13.6 | n/a | -51% | -47% |
| Stage: queued to claimed (the wait for a claim) p99 at common load (ms) | n/a | 91.6 | 52.5 | 43.1 | n/a | -53% | -18% |
| Stage: claimed to endpoint (the dispatch to the customer) p50 at common load (ms) | n/a | 6.43 | 4.62 | 3.40 | n/a | -47% | -26% |
| Stage: claimed to endpoint (the dispatch to the customer) p99 at common load (ms) | n/a | 34.2 | 13.2 | 8.32 | n/a | -76% | -37% |
| Statements per unit | 30.5 | 78.5 | 61.9 | 30.6 | +0% | -61% | -51% |
| Commits per unit | 10.9 | 24.4 | 24.1 | 31.9 | +192% | +31% | +32% |
| WAL bytes per unit | 15135 | 21496 | 19188 | 47135 | +211% | +119% | +146% |
| Postgres CPU ms per unit | 8.78 | 21.8 | 13.4 | 14.5 | +65% | -34% | +8% |
| Server CPU ms per unit | 3.30 | 8.95 | 5.35 | 4.60 | +39% | -49% | -14% |
| Error rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | 0 | n/a | n/a | n/a |
| trigger_api_p99_ms (extra) | 6.33 | 36.1 | 8.07 | 7.16 | +13% | -80% | -11% |
| Rounds measured | 1 | 1 | 1 | 1 | | | |
| Verdict | | | | | better (holds 1.7x the load) | better (holds 2.5x the load) | better (holds 5x the load) |
| First step that broke (load: reason) | 500: shed 2.5%; 226 of 5849 units unfinished; start p99 2952 ms | 300: shed 4.0%; start p99 10702 ms | 150: shed 5.0%; start p99 1338 ms | 800: shed 26.4%; start p99 14022 ms | | | |


## How to read this run

- Four columns, one session, one box. A is `master` at `ac094a3c8`, B is `v2-before`
  at `950e5aa80`, C is `v2-evening` at `f35d1942b`, and D is `v2-final` at `731614ee2`. The names are labels of builds. All four
  were built from their commits and measured back to back on the same 4 vCPU, 8 GB sandbox, with
  Postgres and Redis in Docker on the same host, the load generator and the customer endpoint on
  the same four cores. Read every figure as relative to the other columns.
- Nothing here is carried over from the earlier matrix. All four columns were rerun, so A and C
  differ from the numbers that report printed: the box state differs, the harness now warms
  every rate area before measuring, and Postgres now counts statements with
  `pg_stat_statements.track=top`, so a statement is a round trip a client sent. The earlier
  report counted the statements functions run inside a statement as well (`track=all`), which is
  why C shows 62 statements per HTTP run here and 90 there. Compare columns inside one report
  only.
- Rounds. Every cell is a fresh database and a fresh server. The ten headline areas (HTTP runs,
  worker runs at 100 and 1,000 streams, the chain of 50, fan-out, the diamond, event resume,
  webhooks, API reads) ran three rounds each, round one of every area before round two, and the
  binaries rotate their order from round to round. Schedules, the 5 level DAG, job chaining,
  both SSE areas and the tenants area ran one round each, because one full round of everything
  took 2 hours 10 minutes and the schedules area alone takes about nine minutes a cell (it waits
  for a cron minute). The whole run took 4 hours 33 minutes, over the 3 hour plan, even with the
  brief's fallback of one round for the rest. A figure is the median of the rounds with the
  lowest to the highest in brackets.
- Noisy. A column is marked noisy when its rounds disagree by more than 2x in maximum load, or by
  more than 2x and 10 ms in the p99 of the latency the area is about. 27 of the 84 measured
  columns are noisy. The ladder is coarse (a step is 1.5x to 2x apart), so
  one round landing on the next step is already a 2x. The sandbox adds to it: round one of HTTP
  runs held 150 a second for A and 200 for D and rounds two and three held 500 for both, the
  first round being the one on a cold box. Noisy cells are marked in the tables; read a verdict
  with a noisy mark as a tendency.
- A step that held every rung is a floor, not a maximum: D held the whole ladder for the chain of
  50 (8 chains a second), the fan-out (4 together), 10,000 schedules, and both SSE areas. The real
  maximum is above the top rung and the ladder needs a higher one.
- Every cell is valid: the customer endpoint never fails, and no cell had an endpoint circuit
  open.

## D against the earlier builds

D is better. D against the earlier columns, from the summary table:

- D against A (master): better in 15 of 16 areas, worse in none, log drains not measured. At
  least nine are a gap of 2x or more: the chain of 50 (8 against 4), fan-out (4 against 2), the
  5 level DAG (40 against 0), the diamond (75 against 25), 10,000 schedules (10,000 against 0),
  job chaining (100 against 0), webhooks (200 against 0), API reads (800 against 0) and 10,000
  SSE streams (10,000 against 0). A zero is a master that missed the objective at its first
  rung. Worker runs are better too. HTTP runs and tenants are a tie at 500 a second, and
  D wins the tie on start p99 (40 ms against 55 ms for HTTP runs, noisy).
- D against B: better in 13, worse in 2. The two are a webhook start
  p99 of 66 ms against 58 ms at the same maximum, and 1,000 SSE streams at a stream p99 of 54 ms
  against 20 ms, both one round or inside the noise.
- D against C (the previous matrix): better in 14, worse in 1. The worse one is API reads, 800 a
  second against 1,600. C held 1,600 in two of three rounds and D held 800 in all three, and the
  statement shape and cost of a read are identical in the two (below), so the difference is that
  D shed 2.1% at 1,600 where the limit is 1%. Treat it as a borderline step, not a slower read.
- The event send regression of C is gone: C resumed no wait at all (the 100 wait send timed out),
  D resumes 1,000 with a resume p99 of 609 ms where A and B take 1.2 s.

What did not move: single project HTTP runs. A holds 500 a second and D holds 500, and both shed
at 800 (A sheds 32%, D sheds 40%) because the connection pool answers 429 when it is full and the
four cores are spent (Postgres uses about 1.4 cores, the server 0.6, the rest go to the load
generator). D does it with 40% of the statements at 500 a second (10 against 26 per run), but the box is
the limit, not the code.

## How much can it handle

This is what D held on one 4 vCPU, 8 GB box with Postgres, Redis, the load
generator and the customer endpoint all on the same four cores, with default settings. Medians of
three rounds with the range, unless it says one round. "Held" means the p99 stayed under a second,
no errors, at most 1% shed, and everything that was accepted finished. A bigger box, Postgres on
its own host, or a customer endpoint elsewhere will hold more; the ratios between the columns are
the part to trust.

- Job runs over HTTP, one project: about 500 runs a second from trigger to a finished run, with a
  start p99 of 20 to 25 ms from 100 to 500 a second (range 200 to 500 across the rounds). At 800 a
  second it sheds 40% of the triggers with a 429, and the wait for a claim rises to 230 ms. At
  500 a second that would be 43 million runs a day, but each step was held for 12 seconds, so
  this is a burst figure, not a day long one. With `DB_MAX_CONNS=200` it did not hold more (200, range 200 to 500): the box is out of CPU
  before the pool is.
- Ten projects with limits: 500 triggers a second, one round, the same as master; the step
  above (800) breaks on start p99 of 2.3 s, where the wait for a claim is 2.3 s.
- Worker mode over gRPC: 200 runs a second over 100 connected workers (range 200 to 400) and 200
  over 1,000 (range 150 to 400), twice what B held and 1.3 times C. With the pool at 200 it is
  the same, 200 over 1,000 workers.
- Pipeline chain of 50 steps: 8 chains a second held in every round, which finished about 360
  step runs a second, with a handoff between steps at a p99 of 65 ms. The ladder ends at 8, so this is a
  floor. Master holds 4.
- Fan-out 1,000 wide: 4 fan-outs started together, 4,000 step runs, finish inside the 30 second
  budget in every round at 484 runs a second. This is a floor too.
- Pipeline DAG with 5 levels and fan-in: 40 pipeline runs a second, one round, which is 435 step
  runs a second. At 80 it errors (2.5%).
- Pipeline diamond: 75 pipeline runs a second (range 50 to 100), which is 296 step runs a second,
  with a handoff p99 of 61 ms at the common load and 210 ms at 75 a second. At 100 it sheds 2.6%.
- 10,000 schedules due at once: all 10,000 start within the budget at 439 runs a second, one
  round. This is a floor.
- One event resuming waiting runs: 1,000 waiting runs resumed by one event with a resume p99 of
  609 ms. 2,000 waiting runs do not all finish within 30 seconds (1,000 of 2,000 were left, the
  same as A and B).
- Job chaining, a finished job triggering the next: 100 chains a second, one round, with a
  handoff p99 of 125 ms at the common load. B and C held 200 with the larger pool where D held
  100 (D shed 1.7% at 150), one round each, so rerun it before drawing a conclusion.
- Webhook deliveries, from the customer's answer to the first attempt: 200 triggers a second (range
  150 to 300), the same as B and C. The step above sheds 1.6%.
- API reads, a mix of run list, run detail and dashboard: 800 reads a second in all three rounds
  at a p99 of 13 ms. At 1,600 it sheds 2.1%. Master sheds 72% of the reads at 100 a second.
- Live updates: 1,000 SSE streams open together with a p99 of 54 ms from a run ending to the
  event, and 10,000 open together with a p99 of 230 ms (A leaves 31 of 10,000 without the event).

## Next improvements, ranked

The ranking is by what stands between D and a higher maximum on this box, with the evidence
from this run. The diagnostics (wait events, lock waits, the statement table) are from a separate
pass of the harness with `LOADDIAG_DIR` set, one round per area on D (HTTP runs and API reads
also on master, API reads also on C), sampling the busiest step that held. The raw files stay on
the box; the figures that matter are quoted here.

1. The fixed cost under light load. At 50 runs a second D takes 31 statements and 34 commits per
   HTTP run, where master takes 31 and 12. As the load rises the cost per run falls, because the
   batches fill: 22 statements and 23 commits at 100, 10 statements and 7 commits at 500, where
   master takes 26 and 7. In absolute terms D commits about 1,700 times a second at 50 runs a
   second and about 3,450 at 500, against 590 and 3,250 for master: about 1,100 more commits a
   second at the light end, falling to 200 more at 500. Postgres CPU shows it: D uses 94% of a
   core at 100 runs a second where master uses 44%, and they meet at 500 (130% against 147%).
   The same shape shows in every rate area (the diamond is 41 commits per run at 5 a second and
   6 at 100). The likely source is the background loops, not one statement (the force tick, the
   lag read, the relay, the counter shard flush and the claim loop each commit on their own
   clock), but this run did not attribute it: its diagnostics sampled the busiest held step. A
   diagnostic pass at the 50 a second step would name the loops. A fix that lowers this floor
   moves every light-load figure, and the CPU it frees is what the four cores need at the top.
2. The two largest statements of every area are the same two. `INSERT INTO runs` costs 0.4 to 2.1
   ms of Postgres time per run and `INSERT INTO run_timeline_counts` 0.7 to 2.4 ms per run, with
   0.26 to 0.65 calls per run. In HTTP runs they are 3.4 ms of the 4.6 ms a run costs in the
   statement table, in the chain of 50 the second one alone is the largest line at 2.37 ms per
   run, in job chaining they are first and second, in webhooks second and first, and in fan-out
   first and third. CPU, not waiting, is where the time goes: 51% of the busy readings in HTTP
   runs, 75% in the chain, 86% in fan-out and 88% in event resume are on CPU with no wait event,
   and lock waits are under 1% of them except the diamond (10.7%) and job chaining (2%). Look
   first at what makes the insert into `runs` cost 2 ms (the `moved` CTE, the project check with
   `FOR KEY SHARE`, the indexes) and at whether the timeline counters can be written once per
   batch instead of per run.
3. `project_rate_limits` is the one hot row. In the diamond 10.7% of the busy readings are lock
   waits (6.1% `Lock:transactionid`, 4.6% `Lock:tuple`), and the waiting statement in each of
   the top five lock lines is the `INSERT INTO project_rate_limits ... ON CONFLICT` of one
   project: 186 readings behind another insert of the same row, 55 and 12 behind the insert into
   `runs`, 26 and 14 behind other sessions. The statement costs 2.28 ms per run at 0.27 calls per
   run, the largest in that area. The diamond breaks at 100 runs a second with 2.6% shed and a
   handoff p99 of 805 ms. Master has the same row: its HTTP runs show 31 readings on it. A process
   takes leases of the limit, and the row is still one per project, so a pipeline that creates a
   step run per node still updates it per node.
4. The wait for a claim. At saturation the start latency is the queue wait: at 800 HTTP runs a
   second the p99 start is 231 ms and 227 of it is queued to claimed (trigger to queued 7 ms,
   claimed to endpoint 9 ms); in the tenants area at 200 a second the p99 start is 391 ms and 372
   is the claim wait, and at 800 it is 2.3 s. Below saturation the stages are small (HTTP at 100 a
   second: 2 ms, 15 ms, 5 ms), and the median claim wait is half of B's (12 ms against 24
   ms at 50 a second), which fits the adaptive wake gap. The tail is what remains.
5. Where the pool sheds. Every area that breaks above 500 a second breaks by a 429 (HTTP at 800:
   40%, the diamond at 100: 2.6%, webhooks at 300: 1.6%, API reads at 1,600: 2.1%, job chaining at
   150 with the larger pool: 1.7%). Peak connections at the break are 41 to 52 on the default
   pool. The 200 connection rows hold the same loads or less on this box, so the cause is the
   four cores, but a bigger box will meet the admission limit first, so check that the 1% shed
   line and the pool size agree before you give D more cores.
6. The ladders. D held every step for the chain of 50, fan-out, 10,000 schedules and both SSE
   areas, so those maxima are unknown above the top rung (8, 4, 10,000, 1,000 and 10,000). Add
   rungs before the next matrix, and add a rung between 500 and 800 for HTTP runs, which is where
   the box saturates, and between 1,000 and 2,000 for event resume, which is where D stops.
7. Event resume above 1,000 waiting runs. 2,000 does not finish in 30 s on D, A or B (1,000 of
   2,000 unfinished). D spends 10 statements and 2.9 commits per resumed wait against 37 and 8.8
   for master, so the cost is no longer the writes; the diagnostics show 88% of the busy
   readings on CPU and 0.36 `pg_locks` reads per wait costing 0.21 ms.
8. Webhook deliveries cost more than they should: 51 statements and 38 ms of Postgres CPU per
   delivery at the common load against 37 and 18 on master, with `INSERT INTO webhook_deliveries`
   (0.84 ms per run) and `UPDATE webhook_deliveries` (0.46 ms, 0.45 calls) the third and fourth
   lines. The maximum is the same as B and C because the box saturates first, but the cost per
   delivery is 2x master.

## Decisions taken without asking

- One round for schedules, the 5 level DAG, job chaining, both SSE areas and tenants, for time
  (see above). Schedules is the only area of the brief's headline list that got one round; its
  cell takes about nine minutes because it waits for the cron minute, and three rounds of four
  columns would have added 100 minutes.
- Log drains are not measured: a drain refuses a loopback receiver in every revision and the box
  has no second host. The area has a row and says so.
- The harness warms every rate area before measuring (one unrecorded step at the first rate),
  and the first rung of a burst area is its own warm-up.
- The run stopped once, to move schedules to one round: the schedules cell of A that was running
  was discarded and the matrix resumed with the cells already measured kept (`-resume`). The
  box was not rebooted between.
- The B schedules cell failed its setup once (`POST /v1/jobs/batch` answered 500 "security context
  commit failed"). It was removed and rerun at the end on the same box, and held 4,000. It is
  in the matrix as the rerun. The 500 came from the server at that commit, not the harness, and
  did not recur on the rerun or in any other cell of any column.
- The stage latencies split a start into trigger to queued, queued to claimed and claimed to
  endpoint, from the timestamps the database stamps. They exist for B, C and D; master has no such
  stamps.
- D was built from the working tree at `731614ee2`; the sysbench harness is this branch's, whose
  server code is identical to `731614ee2`.

## Harness changes in this run

- `-rounds` repeats every cell on a fresh database and server, `-single-round-areas` names the
  areas that run once, and `-resume` skips the cells already measured. Round one of every area
  runs before round two, and the order of the binaries rotates from round to round.
- The report has four columns, the median with the range, a noisy mark, the three comparisons of
  D, the stage latencies, a cost summary and a `chart` array in `capacity.json` with one row per
  column of every area (maximum load, throughput, the primary latency, statements, commits, WAL
  bytes, Postgres and server CPU per unit, all as median, min, max and the value of each round).
- `capacity.sh` takes four refs, `-r`, `-1`, `-b` (use the binaries in the output directory) and
  `-R` (resume), and sets `SYSBENCH_STATEMENT_TRACK=top`.

## Rerunning

`test/loadtest/sysbench/capacity.sh -r 3 -1 <areas>` builds the four refs, runs the matrix and
rewrites `capacity.md` and `capacity.json` next to this file. This file is written by hand and is
appended to the generated report; it is not regenerated. With no refs it measures `ac094a3c8`,
`950e5aa80`, `f35d1942b` and the ref `v2-local`; pass four refs to measure others. `-a 01-http-runs -c default` reruns one area and
leaves the other cells in place. Plan on about 65 minutes a round for every area on every column
on 4 vCPU and 8 GB, and nothing else on the box while it runs.
