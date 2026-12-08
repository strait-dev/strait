# Capacity matrix

Generated 2026-12-08T19:01:12Z on one box of 4 vCPU and 8 GB shared by the server, Postgres, Redis, the load generator and the customer endpoint. Read every figure as relative to the other columns, not as what a production node does.

Columns: **A** is master ac094a3c8, **B** is v2-before 950e5aa80, **C** is v2-head f35d1942b.

Objective for a rate area: p99 trigger to start under 1s, no errors, shed under 1%, every accepted unit finished.

Objective for a burst area: no errors, shed under 1%, the whole batch finished within its budget (30s unless the area says otherwise).

A verdict compares the maximum sustainable load of C with the other column: better above +10%, worse below -10%, and when the maximum is the same, by start p99 at the common load. A cell with a tripped endpoint circuit is invalid and is not compared.

## Summary

| Area | Unit | A max | B max | C max | C vs A | C vs B |
|---|---|---:|---:|---:|---|---|
| HTTP job runs, trigger to start to complete | triggers/s | 200 | 50 | 50 | worse (holds 0.25x the load) | same (same maximum load) |
| Worker-mode runs over 100 gRPC streams | triggers/s | 50 | 50 | 100 | better (holds 2x the load) | better (holds 2x the load) |
| Worker-mode runs over 1,000 gRPC streams | triggers/s | 0 | 50 | 50 | better (holds 50 where the other column held no step) | worse (same maximum load, start p99 586 ms against 202 ms) |
| Workflow chain of 50 steps | chains/s | 0 | 1 | 0 | worse (same maximum load, start p99 440 ms against 145 ms) | worse (holds no step where the other column holds 1) |
| Workflow fan-out 1,000 wide | fan-outs started together | 2 | 1 | 0 | worse (holds no step where the other column holds 2) | worse (holds no step where the other column holds 1) |
| Workflow DAG: 5 levels with fan-in | runs/s | 0 | 0 | 5 | better (holds 5 where the other column held no step) | better (holds 5 where the other column held no step) |
| Workflow DAG: a diamond | runs/s | 50 | 25 | 10 | worse (holds 0.2x the load) | worse (holds 0.4x the load) |
| Schedules: 10,000 due at once and steady cron | schedules due at once | 0 | 4000 | 1000 | better (holds 1000 where the other column held no step) | worse (holds 0.25x the load) |
| Event send that resumes N waiting runs | waiting runs resumed by one event | 1000 | 300 | 0 | worse (holds no step where the other column holds 1000) | worse (holds no step where the other column holds 300) |
| Job chaining: a completed job triggers the next | chains/s | 0 | 50 | 25 | better (holds 25 where the other column held no step) | worse (holds 0.5x the load) |
| Log drain deliveries | triggers/s | n/a | n/a | n/a | n/a (C not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) | n/a (C not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) |
| Webhook deliveries: run completed to first attempt | triggers/s | 0 | 75 | 50 | better (holds 50 where the other column held no step) | worse (holds 0.67x the load) |
| API reads under load: run list, run detail, dashboard | reads/s | 0 | 400 | 400 | better (holds 400 where the other column held no step) | worse (same maximum load, read p99 42 ms against 14 ms) |
| Live updates: 1,000 SSE streams | streams open together | 1000 | 1000 | 1000 | worse (same maximum load, stream p99 207 ms against 123 ms) | worse (same maximum load, stream p99 207 ms against 85 ms) |
| Live updates: 10,000 SSE streams | streams open together | 0 | 10000 | 10000 | better (holds 10000 where the other column held no step) | better (same maximum load, stream p99 457 ms against 708 ms) |
| Multi-tenant: 10 projects with run limits | triggers/s | 0 | 50 | 50 | better (holds 50 where the other column held no step) | worse (same maximum load, start p99 199 ms against 132 ms) |

## HTTP job runs, trigger to start to complete

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 200 | 50 | 50 | -75% | +0% |
| Units per second completed at that load | 187 | 47.5 | 48.2 | -74% | +1% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 45.6 | 79.4 | 76.1 | +67% | -4% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 88.6 | 134 | 136 | +53% | +2% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 57.5 | 90.2 | 90.4 | +57% | +0% |
| Commits per unit | 10.9 | 20.4 | 23.6 | +116% | +15% |
| WAL bytes per unit | 10756 | 18848 | 17555 | +63% | -7% |
| Postgres CPU ms per unit | 14.5 | 33.6 | 33.6 | +132% | -0% |
| Server CPU ms per unit | 7.02 | 14.0 | 12.8 | +83% | -8% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 20.6 | 43.0 | 46.5 | +125% | +8% |
| Verdict | | | | worse (holds 0.25x the load) | same (same maximum load) |
| First step that broke (load: reason) | 300: shed 2.0%; start p99 1593 ms | 100: shed 1.9%; start p99 1019 ms | 100: shed 2.5%; start p99 1924 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 100 | 50 | 50 | -50% | +0% |
| Units per second completed at that load | 99.9 | 47.3 | 48.6 | -51% | +3% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 41.5 | 49.9 | 159 | +282% | +218% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 87.9 | 98.5 | 460 | +423% | +367% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 58.3 | 109 | 76.0 | +30% | -30% |
| Commits per unit | 11.0 | 24.2 | 16.7 | +52% | -31% |
| WAL bytes per unit | 9025 | 27793 | 17144 | +90% | -38% |
| Postgres CPU ms per unit | 12.5 | 30.2 | 38.9 | +210% | +29% |
| Server CPU ms per unit | 5.88 | 11.8 | 12.9 | +120% | +10% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 20.8 | 29.6 | 114 | +448% | +285% |
| Verdict | | | | worse (holds 0.5x the load) | worse (same maximum load, start p99 460 ms against 99 ms) |
| First step that broke (load: reason) | 150: step failed: count runs: unexpected EOF | 100: shed 4.2% | 100: shed 3.3%; start p99 1137 ms | | |

## Worker-mode runs over 100 gRPC streams

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 50 | 50 | 100 | +100% | +100% |
| Units per second completed at that load | 41.3 | 49.0 | 93.3 | +126% | +90% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 175 | 172 | 48.8 | -72% | -72% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 719 | 471 | 97.9 | -86% | -79% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 75.2 | 94.6 | 120 | +60% | +27% |
| Commits per unit | 17.7 | 24.0 | 27.8 | +57% | +16% |
| WAL bytes per unit | 16331 | 23726 | 22774 | +39% | -4% |
| Postgres CPU ms per unit | 33.5 | 37.5 | 30.8 | -8% | -18% |
| Server CPU ms per unit | 14.6 | 14.3 | 9.85 | -32% | -31% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| connect_secs (extra) | 2.95 | 1.50 | 0.16 | -95% | -89% |
| streams (extra) | 100 | 100 | 100 | +0% | +0% |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 119 | 95.2 | 27.5 | -77% | -71% |
| Verdict | | | | better (holds 2x the load) | better (holds 2x the load) |
| First step that broke (load: reason) | 100: shed 16.6%; start p99 9608 ms | 100: start p99 8973 ms | 150: shed 1.7%; start p99 16372 ms | | |

## Worker-mode runs over 1,000 gRPC streams

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 50 | 50 | n/a | +0% |
| Units per second completed at that load | 0 | 49.6 | 48.6 | n/a | -2% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 563 | 92.4 | 156 | -72% | +69% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 1374 | 202 | 586 | -57% | +190% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 77.6 | 129 | 99.9 | +29% | -22% |
| Commits per unit | 22.4 | 34.5 | 22.3 | -1% | -35% |
| WAL bytes per unit | 18990 | 32032 | 24042 | +27% | -25% |
| Postgres CPU ms per unit | 37.6 | 38.1 | 39.1 | +4% | +3% |
| Server CPU ms per unit | 16.2 | 15.2 | 14.9 | -8% | -2% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| connect_secs (extra) | 7.56 | 3.75 | 1.13 | -85% | -70% |
| streams (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 125 | 54.7 | 73.1 | -42% | +34% |
| Verdict | | | | better (holds 50 where the other column held no step) | worse (same maximum load, start p99 586 ms against 202 ms) |
| First step that broke (load: reason) | 50: start p99 1374 ms | 100: start p99 5359 ms | 100: shed 1.7%; start p99 11185 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 50 | 50 | 50 | +0% | +0% |
| Units per second completed at that load | 46.2 | 47.6 | 49.2 | +7% | +3% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 92.6 | 119 | 220 | +138% | +85% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 366 | 784 | 542 | +48% | -31% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 93.4 | 118 | 90.0 | -4% | -24% |
| Commits per unit | 26.6 | 31.9 | 19.3 | -27% | -39% |
| WAL bytes per unit | 19485 | 28920 | 22866 | +17% | -21% |
| Postgres CPU ms per unit | 31.7 | 42.3 | 42.2 | +33% | -0% |
| Server CPU ms per unit | 14.1 | 15.9 | 13.6 | -4% | -15% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| connect_secs (extra) | 12.1 | 7.25 | 1.44 | -88% | -80% |
| streams (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 107 | 73.0 | 116 | +9% | +59% |
| Verdict | | | | worse (same maximum load, start p99 542 ms against 366 ms) | better (same maximum load, start p99 542 ms against 784 ms) |
| First step that broke (load: reason) | 100: shed 14.8%; start p99 5628 ms | 100: shed 1.7%; start p99 4643 ms | 100: start p99 6684 ms | | |

## Workflow chain of 50 steps

Load unit: chains/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 1 | 0 | n/a | -100% |
| Units per second completed at that load | 0 | 34.5 | 0 | n/a | -100% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 93.8 | 110 | 172 | +83% | +57% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 145 | 214 | 440 | +203% | +105% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 1039 | 264 | 1093 | +5% | +314% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 80.4 | 158 | 157 | +95% | -1% |
| Commits per unit | 30.3 | 46.0 | 54.1 | +78% | +18% |
| WAL bytes per unit | 13357 | 28712 | 26195 | +96% | -9% |
| Postgres CPU ms per unit | 27.4 | 51.6 | 65.6 | +140% | +27% |
| Server CPU ms per unit | 9.98 | 18.7 | 24.8 | +148% | +32% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 50 | 50 | 50 | +0% | +0% |
| Verdict | | | | worse (same maximum load, start p99 440 ms against 145 ms) | worse (holds no step where the other column holds 1) |
| First step that broke (load: reason) | 0.5: handoff p99 1039 ms | 2: handoff p99 1373 ms | 0.5: handoff p99 1093 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 1 | 0.50 | n/a | -50% |
| Units per second completed at that load | 0 | 30.6 | 19.3 | n/a | -37% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 166 | 174 | 233 | +40% | +34% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 1093 | 200 | 413 | -62% | +106% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 1072 | 264 | 341 | -68% | +29% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 83.8 | 159 | 156 | +87% | -2% |
| Commits per unit | 32.0 | 46.9 | 50.8 | +59% | +8% |
| WAL bytes per unit | 40946 | 34321 | 25804 | -37% | -25% |
| Postgres CPU ms per unit | 35.9 | 56.3 | 64.8 | +81% | +15% |
| Server CPU ms per unit | 17.7 | 23.0 | 25.7 | +45% | +12% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 50 | 50 | 50 | +0% | +0% |
| Verdict | | | | better (holds 0.50 where the other column held no step) | worse (holds 0.5x the load) |
| First step that broke (load: reason) | 0.5: start p99 1093 ms; handoff p99 1072 ms | 2: 246 of 2000 units unfinished; handoff p99 1806 ms | 1: handoff p99 1045 ms | | |

## Workflow fan-out 1,000 wide

Load unit: fan-outs started together. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 2 | 1 | 0 | -100% | -100% |
| Units per second completed at that load | 92.5 | 58.0 | 0 | -100% | -100% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 284 | 343 | 1222 | +331% | +256% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 284 | 343 | 1222 | +331% | +256% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 12800 | 16743 | 27002 | +111% | +61% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 78.1 | 121 | 103 | +31% | -15% |
| Commits per unit | 22.7 | 32.6 | 29.4 | +29% | -10% |
| WAL bytes per unit | 19827 | 32243 | 22731 | +15% | -29% |
| Postgres CPU ms per unit | 16.3 | 27.3 | 38.9 | +139% | +43% |
| Server CPU ms per unit | 12.5 | 16.6 | 22.5 | +81% | +36% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 333 | n/a | n/a |
| steps_per_run (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| Verdict | | | | worse (holds no step where the other column holds 2) | worse (holds no step where the other column holds 1) |
| First step that broke (load: reason) | 3: 1117 of 3000 units unfinished; took 32 s of a 30 s budget | 2: 763 of 2000 units unfinished | 1: 333 of 1000 units unfinished | | |

## Workflow DAG: 5 levels with fan-in

Load unit: runs/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 0 | 5 | n/a | n/a |
| Units per second completed at that load | 0 | 0 | 49.0 | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 42.5 | 24.0 | 35.1 | -17% | +46% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 550 | 35.5 | 74.7 | -86% | +111% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 1017 | 1004 | 991 | -2% | -1% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 73.7 | 136 | 132 | +79% | -3% |
| Commits per unit | 25.2 | 39.5 | 39.5 | +56% | -0% |
| WAL bytes per unit | 10769 | 28083 | 23983 | +123% | -15% |
| Postgres CPU ms per unit | 20.8 | 22.5 | 34.4 | +65% | +53% |
| Server CPU ms per unit | 8.52 | 8.11 | 12.3 | +45% | +52% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 11 | 11 | 11 | +0% | +0% |
| Verdict | | | | better (holds 5 where the other column held no step) | better (holds 5 where the other column held no step) |
| First step that broke (load: reason) | 2: handoff p99 1017 ms | 2: handoff p99 1004 ms | 10: handoff p99 5738 ms | | |

## Workflow DAG: a diamond

Load unit: runs/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 50 | 25 | 10 | -80% | -60% |
| Units per second completed at that load | 189 | 97.1 | 38.9 | -79% | -60% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 21.1 | 20.7 | 56.4 | +168% | +172% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 38.6 | 226 | 178 | +360% | -21% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 860 | 530 | 569 | -34% | +7% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 88.1 | 173 | 159 | +81% | -8% |
| Commits per unit | 31.4 | 49.9 | 47.8 | +52% | -4% |
| WAL bytes per unit | 15817 | 28290 | 26029 | +65% | -8% |
| Postgres CPU ms per unit | 16.1 | 27.5 | 53.8 | +234% | +95% |
| Server CPU ms per unit | 6.25 | 10.8 | 20.9 | +235% | +93% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 4 | 4 | 4 | +0% | +0% |
| Verdict | | | | worse (holds 0.2x the load) | worse (holds 0.4x the load) |
| First step that broke (load: reason) | 100: handoff p99 7087 ms | 50: shed 1.5%; handoff p99 11978 ms | 25: handoff p99 8498 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 10 | 10 | 10 | +0% | +0% |
| Units per second completed at that load | 38.8 | 39.2 | 38.4 | -1% | -2% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 49.5 | 36.0 | 121 | +144% | +235% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 268 | 85.3 | 516 | +92% | +505% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 389 | 444 | 985 | +154% | +122% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 87.5 | 167 | 155 | +78% | -7% |
| Commits per unit | 29.3 | 50.0 | 47.0 | +60% | -6% |
| WAL bytes per unit | 11971 | 28203 | 26149 | +118% | -7% |
| Postgres CPU ms per unit | 26.7 | 43.9 | 66.9 | +151% | +52% |
| Server CPU ms per unit | 14.5 | 18.2 | 23.2 | +60% | +28% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 4 | 4 | 4 | +0% | +0% |
| Verdict | | | | worse (same maximum load, start p99 516 ms against 268 ms) | worse (same maximum load, start p99 516 ms against 85 ms) |
| First step that broke (load: reason) | 25: handoff p99 4119 ms | 25: handoff p99 7663 ms | 25: handoff p99 8403 ms | | |

## Schedules: 10,000 due at once and steady cron

Load unit: schedules due at once. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 4000 | 1000 | n/a | -75% |
| Units per second completed at that load | 0 | 268 | 84.3 | n/a | -69% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | 2488 | 10427 | n/a | +319% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | 3779 | 15274 | n/a | +304% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 0.01 | 41.5 | 59.3 | +700882% | +43% |
| Commits per unit | 0.01 | 7.96 | 14.0 | +106618% | +75% |
| WAL bytes per unit | 0.04 | 17502 | 18941 | +43968957% | +8% |
| Postgres CPU ms per unit | 0.53 | 6.88 | 26.2 | +4859% | +280% |
| Server CPU ms per unit | 0.32 | 2.17 | 7.33 | +2169% | +238% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 1000 | 0 | 0 | -100% | n/a |
| Verdict | | | | better (holds 1000 where the other column held no step) | worse (holds 0.25x the load) |
| First step that broke (load: reason) | 1000: 1300 of 1300 units unfinished | 10000: took 47 s of a 30 s budget | 4000: took 39 s of a 30 s budget | | |

## Event send that resumes N waiting runs

Load unit: waiting runs resumed by one event. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 1000 | 300 | 0 | -100% | -100% |
| Units per second completed at that load | 57.2 | 39.5 | 0 | -100% | -100% |
| Resume (event send to next step start) p50 at common load (ms) | 1520 | 1280 | n/a | n/a | n/a |
| Resume (event send to next step start) p99 at common load (ms) | 2347 | 2360 | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 70.0 | 129 | 150 | +115% | +16% |
| Commits per unit | 14.2 | 21.0 | 42.6 | +201% | +103% |
| WAL bytes per unit | 11124 | 25769 | 23440 | +111% | -9% |
| Postgres CPU ms per unit | 35.1 | 49.2 | 115 | +228% | +134% |
| Server CPU ms per unit | 12.3 | 14.1 | 63.9 | +420% | +353% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_resumed (extra) | 0 | 0 | 100 | n/a | n/a |
| parked (extra) | 100 | 100 | 100 | +0% | +0% |
| resolved (extra) | 100 | 100 | 0 | -100% | -100% |
| send_ms (extra) | 2322 | 2352 | 30024 | +1193% | +1177% |
| Verdict | | | | worse (holds no step where the other column holds 1000) | worse (holds no step where the other column holds 300) |
| First step that broke (load: reason) | 2000: 1000 of 2000 units unfinished | 1000: 17 of 1000 units unfinished; took 31 s of a 30 s budget | 100: 100 of 100 units unfinished | | |

## Job chaining: a completed job triggers the next

Load unit: chains/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 50 | 25 | n/a | -50% |
| Units per second completed at that load | 0 | 97.9 | 49.0 | n/a | -50% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 52.8 | 62.9 | 123 | +134% | +96% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 84.8 | 132 | 277 | +226% | +110% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | 203 | 646 | n/a | +219% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 43.0 | 92.2 | 80.8 | +88% | -12% |
| Commits per unit | 9.79 | 24.3 | 20.7 | +112% | -15% |
| WAL bytes per unit | 6500 | 19706 | 17584 | +171% | -11% |
| Postgres CPU ms per unit | 14.1 | 32.9 | 38.0 | +171% | +16% |
| Server CPU ms per unit | 6.25 | 11.8 | 13.4 | +114% | +14% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| chained_runs (extra) | 0 | 450 | 450 | n/a | +0% |
| Verdict | | | | better (holds 25 where the other column held no step) | worse (holds 0.5x the load) |
| First step that broke (load: reason) | 25: 300 of 600 units unfinished | 75: start p99 1430 ms; handoff p99 1445 ms | 50: start p99 4753 ms; handoff p99 4787 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 50 | 0 | n/a | -100% |
| Units per second completed at that load | 0 | 90.2 | 0 | n/a | -100% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 64.1 | 56.9 | 123 | +92% | +117% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 172 | 109 | 326 | +89% | +200% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | 594 | 1776 | n/a | +199% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 42.1 | 96.4 | 83.1 | +97% | -14% |
| Commits per unit | 9.42 | 22.5 | 20.8 | +121% | -8% |
| WAL bytes per unit | 6105 | 19993 | 20021 | +228% | +0% |
| Postgres CPU ms per unit | 18.3 | 26.6 | 40.4 | +121% | +52% |
| Server CPU ms per unit | 9.40 | 10.7 | 12.0 | +27% | +12% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| chained_runs (extra) | 0 | 450 | 450 | n/a | +0% |
| Verdict | | | | worse (same maximum load, start p99 326 ms against 172 ms) | worse (holds no step where the other column holds 50) |
| First step that broke (load: reason) | 25: 300 of 600 units unfinished | 75: start p99 1273 ms; handoff p99 1296 ms | 25: handoff p99 1776 ms | | |

## Log drain deliveries

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | n/a | n/a | n/a | n/a | n/a |
| Units per second completed at that load | n/a | n/a | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | n/a | n/a | n/a | n/a | n/a |
| Commits per unit | n/a | n/a | n/a | n/a | n/a |
| WAL bytes per unit | n/a | n/a | n/a | n/a | n/a |
| Postgres CPU ms per unit | n/a | n/a | n/a | n/a | n/a |
| Server CPU ms per unit | n/a | n/a | n/a | n/a | n/a |
| Error rate at common load (%) | n/a | n/a | n/a | n/a | n/a |
| Shed rate at common load (%) | n/a | n/a | n/a | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | n/a | n/a | n/a | n/a | n/a |
| Verdict | | | | n/a (C not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) | n/a (C not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) |
| First step that broke (load: reason) | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them | | |

## Webhook deliveries: run completed to first attempt

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 75 | 50 | n/a | -33% |
| Units per second completed at that load | 0 | 71.3 | 46.9 | n/a | -34% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 54.9 | 51.5 | 94.6 | +72% | +83% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 107 | 77.1 | 187 | +75% | +143% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | 6560 | 45.8 | 177 | -97% | +287% |
| Statements per unit | 73.5 | 152 | 120 | +63% | -21% |
| Commits per unit | 17.8 | 37.2 | 29.9 | +68% | -20% |
| WAL bytes per unit | 14769 | 28015 | 24159 | +64% | -14% |
| Postgres CPU ms per unit | 24.2 | 41.1 | 61.7 | +155% | +50% |
| Server CPU ms per unit | 8.70 | 15.8 | 24.3 | +179% | +54% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0.33 | 0 | 0 | -100% | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| deliveries_missing (extra) | 0 | 0 | 0 | n/a | n/a |
| Verdict | | | | better (holds 50 where the other column held no step) | worse (holds 0.67x the load) |
| First step that broke (load: reason) | 25: delivery p99 6560 ms | 100: shed 3.3% | 75: start p99 4908 ms | | |

## API reads under load: run list, run detail, dashboard

Load unit: reads/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 400 | 400 | n/a | +0% |
| Units per second completed at that load | 0 | 400 | 400 | n/a | -0% |
| Read (all routes) p50 at common load (ms) | 223 | 2.68 | 7.98 | -96% | +198% |
| Read (all routes) p99 at common load (ms) | 8376 | 13.6 | 41.5 | -100% | +206% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 20.1 | 4.90 | 5.55 | -72% | +13% |
| Commits per unit | 4.54 | 2.43 | 3.11 | -32% | +28% |
| WAL bytes per unit | 3082 | 27.6 | 3561 | +16% | +12810% |
| Postgres CPU ms per unit | 152 | 2.95 | 7.44 | -95% | +152% |
| Server CPU ms per unit | 9.01 | 1.83 | 4.64 | -49% | +153% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 69.6 | 0 | 0 | -100% | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| seed_runs (extra) | 2819 | 2947 | 2872 | +2% | -3% |
| Verdict | | | | better (holds 400 where the other column held no step) | worse (same maximum load, read p99 42 ms against 14 ms) |
| First step that broke (load: reason) | 100: shed 69.6%; read p99 8376 ms | 800: shed 12.1% | 800: shed 31.8% | | |

## Live updates: 1,000 SSE streams

Load unit: streams open together. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 1000 | 1000 | 1000 | +0% | +0% |
| Units per second completed at that load | 22.7 | 23.2 | 23.4 | +3% | +1% |
| Stream event (run ended to event received) p50 at common load (ms) | 70.1 | 46.2 | 97.8 | +40% | +112% |
| Stream event (run ended to event received) p99 at common load (ms) | 123 | 85.1 | 207 | +68% | +143% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 10.5 | 13.7 | 15.9 | +51% | +15% |
| Commits per unit | 4.81 | 5.44 | 5.48 | +14% | +1% |
| WAL bytes per unit | 556 | 902 | 366 | -34% | -59% |
| Postgres CPU ms per unit | 12.2 | 9.45 | 10.2 | -16% | +8% |
| Server CPU ms per unit | 9.48 | 6.14 | 6.86 | -28% | +12% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| open_retries (extra) | 1633 | 916 | 1815 | +11% | +98% |
| open_secs (extra) | 4.71 | 3.57 | 4.46 | -5% | +25% |
| server_rss_mb (extra) | 188 | 158 | 141 | -25% | -10% |
| streams_open_before_run_ended (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| streams_opened (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| streams_with_terminal_event (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| Verdict | | | | worse (same maximum load, stream p99 207 ms against 123 ms) | worse (same maximum load, stream p99 207 ms against 85 ms) |
| First step that broke (load: reason) | held every step | held every step | held every step | | |

## Live updates: 10,000 SSE streams

Load unit: streams open together. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 10000 | 10000 | n/a | +0% |
| Units per second completed at that load | 0 | 164 | 164 | n/a | -0% |
| Stream event (run ended to event received) p50 at common load (ms) | 310 | 368 | 263 | -15% | -29% |
| Stream event (run ended to event received) p99 at common load (ms) | 680 | 708 | 457 | -33% | -36% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 2.92 | 3.58 | 5.63 | +93% | +57% |
| Commits per unit | 2.34 | 2.47 | 2.48 | +6% | +1% |
| WAL bytes per unit | 71.3 | 363 | 79.8 | +12% | -78% |
| Postgres CPU ms per unit | 2.96 | 1.79 | 2.20 | -26% | +23% |
| Server CPU ms per unit | 4.44 | 3.57 | 4.47 | +1% | +25% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| open_retries (extra) | 44798 | 30445 | 48344 | +8% | +59% |
| open_secs (extra) | 24.4 | 15.8 | 21.6 | -11% | +37% |
| server_rss_mb (extra) | 1289 | 942 | 864 | -33% | -8% |
| streams_open_before_run_ended (extra) | 10000 | 10000 | 10000 | +0% | +0% |
| streams_opened (extra) | 10000 | 10000 | 10000 | +0% | +0% |
| streams_with_terminal_event (extra) | 9969 | 10000 | 10000 | +0% | +0% |
| Verdict | | | | better (holds 10000 where the other column held no step) | better (same maximum load, stream p99 457 ms against 708 ms) |
| First step that broke (load: reason) | 10000: 31 of 10000 units unfinished | held every step | held every step | | |

## Multi-tenant: 10 projects with run limits

Load unit: triggers/s. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 50 | 50 | n/a | +0% |
| Units per second completed at that load | 0 | 47.7 | 49.3 | n/a | +3% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 132 | 65.5 | 99.0 | -25% | +51% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 572 | 132 | 199 | -65% | +51% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 50.9 | 102 | 90.2 | +77% | -12% |
| Commits per unit | 9.29 | 22.2 | 21.0 | +126% | -6% |
| WAL bytes per unit | 10526 | 21266 | 20802 | +98% | -2% |
| Postgres CPU ms per unit | 29.6 | 33.3 | 35.5 | +20% | +7% |
| Server CPU ms per unit | 11.8 | 12.7 | 13.4 | +13% | +6% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 1.67 | 0 | 0 | -100% | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 114 | 31.4 | 54.3 | -52% | +73% |
| Verdict | | | | better (holds 50 where the other column held no step) | worse (same maximum load, start p99 199 ms against 132 ms) |
| First step that broke (load: reason) | 50: shed 1.7% | 100: shed 2.7% | 100: start p99 2130 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 50 | 0 | 50 | +0% | n/a |
| Units per second completed at that load | 49.4 | 0 | 47.3 | -4% | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 113 | 196 | 155 | +36% | -21% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 338 | 953 | 419 | +24% | -56% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 51.7 | 72.4 | 81.2 | +57% | +12% |
| Commits per unit | 9.95 | 16.4 | 18.6 | +87% | +13% |
| WAL bytes per unit | 10684 | 20450 | 19040 | +78% | -7% |
| Postgres CPU ms per unit | 26.7 | 40.4 | 39.2 | +47% | -3% |
| Server CPU ms per unit | 11.8 | 14.0 | 13.0 | +10% | -7% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 1.67 | 0 | n/a | -100% |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 81.1 | 483 | 94.9 | +17% | -80% |
| Verdict | | | | worse (same maximum load, start p99 419 ms against 338 ms) | better (holds 50 where the other column held no step) |
| First step that broke (load: reason) | 100: shed 2.4% | 50: shed 1.7% | 100: shed 3.3%; start p99 3184 ms | | |


## How to read this run

- One round, one box (4 vCPU, 8 GB, Postgres and Redis in Docker on the same host). Read every
  figure as relative. A ladder step is a factor of 1.5 to 2 apart, so a maximum is only good to
  one step, and a step that sheds 1.5% against the 1% limit decides a whole row. A zero maximum
  means the first step already missed the objective; the last row of each table says which
  objective and by how much.
- A and B ran in the first pass, C ran last, all with the same harness on the same box. C is the
  head of v2-local at the time, `f35d1942b`. The first pass also ran C at `008e50888`, which was
  the head when the matrix started; those cells are kept in the raw results and the moves between
  the two heads are listed below.
- Every cell is valid: the customer endpoint never fails, and no cell had an endpoint circuit
  open. The circuit count of each step is the last row of its table.
- Pool rows (`DB_MAX_CONNS=200`) exist for HTTP runs, multi-tenant, the 1,000 stream workers,
  the 50 step chain, the diamond and job chaining, the areas whose load reaches the pool.
- Load units per area: triggers a second for the job areas, workflow runs a second for DAGs,
  chains a second for the chain area, and a batch size for the burst areas (fan-outs started
  together, schedules due at once, waiting runs resumed by one event, streams open together).

## Decisions taken without asking

- The brief named `f3d40a01a` as the base of v2-local, which was already behind. The branch is
  cut from v2-local and rebased onto its head, `f35d1942b`.
- B is `950e5aa80`, the v2 head benchmarked before the P3 work. It still builds.
- Log drains are not measured: a drain refuses a loopback receiver in every revision and the box
  has no second host. The area has a row and says so.
- SSE: the project activity stream is fed by change data capture on master, which the harness
  replaces with a fake, so the area measures the per run stream. The streams watch 10 runs held
  by a slow endpoint, 1,000 or 10,000 streams spread over them, and the figure is how long after
  a run ended each stream got the event. An open reads the run, so a busy pool answers 429 and
  the client opens again; the retries are in the extra figures.
- Event waits: each waiting run has its own event key (`{{run}}` in the key), parked at a modest
  rate because admission control sheds a 100 wide burst of workflow triggers. One prefix send
  resumes the batch and the figure is send to the next step starting.
- Webhooks are measured from the customer's answer to the first attempt at a local receiver.
- Setup calls (create workflow, key, subscription, batch) wait out a 429 and are not measured.
  A fresh server also gets 3 seconds before setup, because the first seconds of a fresh database
  shed setup calls.
- Dropped for time, in the order the brief gave: a second round, then the tuned rows of the areas
  that do not reach the pool. No area was dropped except log drains.

## Harness defects found and fixed during the run

- The shed rate and the error rate were divided by 100, so the 1% shed limit never applied. The
  first pass was discarded and rerun.
- Setup calls were not retried on 429, which failed five cells at setup. They were rerun.
- The Postgres container ran out of disk (47 leftover anonymous volumes, 37 GB) and the rerun
  of one batch failed with it. The harness now removes the volumes with the container, and the
  lost cells were rerun.

## Did v2 improve

Yes where the work moved from polling and scans to events and streams, no where one run now
costs more writes than it did.

- Better than master: API reads (master sheds 70% of the dashboard and list reads at 100 a second
  and spends 152 ms of Postgres CPU on one; v2 holds 400 a second at 7 ms), 10,000 SSE streams
  (master leaves 31 of them without the event), the 10,000 schedules area (master makes no
  progress with 1,000 due at once, v2 holds 1,000 to 4,000), the 5 level DAG, and webhook
  deliveries and job chaining (master misses the objective at the first step).
- About the same: 1,000 SSE streams, event waits up to 1,000 at `008e50888`.
- Worse than master: single project HTTP runs (master holds 200 a second, v2 holds 50), the
  diamond (50 against 10 at the head), the 50 step chain and the fan-out at the head, and event
  waits at the head (below).
- Cost per run is the cause of most of the worse rows. A plain HTTP run on master takes 58
  statements, 11 commits, 10.8 KB of WAL and 14.5 ms of Postgres CPU. On v2 it takes 90
  statements, 24 commits, 17.6 KB and 33.6 ms. The diamond takes 88 statements and 16 ms of
  Postgres CPU on master and 159 statements and 54 ms on v2, per step run (the cost unit of a
  workflow area is one step run).

## Moves between the two v2 heads

| Cell | `008e50888` | `f35d1942b` |
|---|---|---|
| Event waits, default | holds 1,000, send to next step p99 2.7 s | the send of 100 waits times out at 30 s (504) every time |
| Job chaining, default and pool 200 | 50 and 50 | 25 and 0 |
| Webhooks | 75 | 50 |
| Chain of 50 | 1 | 0 (0.5 in the pool row) |
| Worker streams, 100 | 0 | 100 |
| 5 level DAG | 0 | 5 |
| HTTP runs, tenants, SSE, reads, schedules | unchanged | unchanged |

The trigger token change (`dd3328f01`) did not lift single project HTTP runs: at the head it
still holds 50 a second and sheds 2.5% at 100.

## Next improvements, ranked by gap

1. Event send, a regression at the head. The send of one event to 100 waiting runs does not
   return within 30 s, where `008e50888` resumed 1,000 in 10 s. It reproduces on every run
   (`sysbench -capacity -areas 07-event-waits`). A bisect found `868e6496a`: settling admission
   at the end of the request made every later enqueue of the same request wait on a refill that
   only its own commit credits. `1a2862855` fixed it: 100 waits resume in 0.36 s and 1,000 in
   5.4 s, at 8 statements per wait.
2. Writes per run on the trigger and run path. 24 commits and 33.6 ms of Postgres CPU per HTTP
   run against 11 and 14.5 on master is why v2 holds a quarter of master's single project load,
   and what the shed is: admission control answers 429 when the pool is busy. The tuned pool row
   does not close the gap (50 against 100 on master), so it is not pool size.
3. Workflow handoff. The diamond holds 10 runs a second at the head against 50 on master, and
   its handoff p99 is 8.5 s at 25 a second. The chain of 50 and the fan-out of 1,000 hold one
   step less than before. The Postgres CPU per workflow run is 2 to 3 times master's.
4. 10,000 schedules due at once. `950e5aa80` held 4,000 and the head holds 1,000, with a start p99
   of 15 s at 1,000.
5. Job chaining and webhooks. Both hold 25 to 75 a second, and both lose ground between the two
   heads.
6. gRPC workers at 1,000 streams. The start p99 is 586 ms at 50 a second against 202 ms for
   `950e5aa80`, and the step above breaks on shed and a start p99 of 11 s.

The cost columns of each area table are the place to start for items 2 and 3: they list
statements, commits, WAL bytes and Postgres CPU per unit for the three binaries side by side.
`LOADDIAG_DIR=<dir>` makes the harness record Postgres statistics, profiles and the outbox state
for a cell, which is the next tool for these.

## Rerunning

`test/loadtest/sysbench/capacity.sh` builds the three refs, runs the matrix and rewrites
`capacity.md` and `capacity.json` next to this file. This file is written by hand and is
appended to the generated report; it is not regenerated. With no arguments it measures `ac094a3c8`, `950e5aa80` and
the head of v2-local; `-a 01-http-runs -c default` reruns one area and leaves the other cells in place.
