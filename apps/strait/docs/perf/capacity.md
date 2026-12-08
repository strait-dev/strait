# Capacity matrix

Generated 2026-12-08T18:26:40Z on one box of 4 vCPU and 8 GB shared by the server, Postgres, Redis, the load generator and the customer endpoint. Read every figure as relative to the other columns, not as what a production node does.

Columns: **A** is master ac094a3c8, **B** is v2-before 950e5aa80, **C** is v2-head 008e50888.

Objective for a rate area: p99 trigger to start under 1s, no errors, shed under 1%, every accepted unit finished.

Objective for a burst area: no errors, shed under 1%, the whole batch finished within its budget (30s unless the area says otherwise).

A verdict compares the maximum sustainable load of C with the other column: better above +10%, worse below -10%, and when the maximum is the same, by start p99 at the common load. A cell with a tripped endpoint circuit is invalid and is not compared.

## Summary

| Area | Unit | A max | B max | C max | C vs A | C vs B |
|---|---|---:|---:|---:|---|---|
| HTTP job runs, trigger to start to complete | triggers/s | 200 | 50.0 | 50.0 | worse (holds 0.25x the load) | worse (same maximum load, start p99 176 ms against 134 ms) |
| Worker-mode runs over 100 gRPC streams | triggers/s | 50.0 | 50.0 | 0 | worse (holds 0x the load) | worse (holds 0x the load) |
| Worker-mode runs over 1,000 gRPC streams | triggers/s | 0 | 50.0 | 50.0 | better (holds 99x the load) | better (same maximum load, start p99 159 ms against 202 ms) |
| Workflow chain of 50 steps | chains/s | 0 | 1.00 | 1.00 | better (holds 99x the load) | better (same maximum load, start p99 127 ms against 214 ms) |
| Workflow fan-out 1,000 wide | fan-outs started together | 2.00 | 1.00 | 1.00 | worse (holds 0.5x the load) | same (same maximum load) |
| Workflow DAG: 5 levels with fan-in | runs/s | 0 | 0 | 0 | same (same maximum load) | worse (same maximum load, start p99 517 ms against 35 ms) |
| Workflow DAG: a diamond | runs/s | 50.0 | 25.0 | 10.0 | worse (holds 0.2x the load) | worse (holds 0.4x the load) |
| Schedules: 10,000 due at once and steady cron | schedules due at once | 0 | 4000 | 1000 | better (holds 99x the load) | worse (holds 0.25x the load) |
| Event send that resumes N waiting runs | waiting runs resumed by one event | 1000 | 300 | 1000 | worse (same maximum load, resume p99 2736 ms against 2347 ms) | better (holds 3.3x the load) |
| Job chaining: a completed job triggers the next | chains/s | 0 | 50.0 | 50.0 | better (holds 99x the load) | better (same maximum load, start p99 112 ms against 132 ms) |
| Log drain deliveries | triggers/s | n/a | n/a | n/a | n/a (C not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) | n/a (C not available: log drains refuse loopback receivers in every revision, and the box has no second host to receive them) |
| Webhook deliveries: run completed to first attempt | triggers/s | 0 | 75.0 | 75.0 | better (holds 99x the load) | worse (same maximum load, start p99 115 ms against 77 ms) |
| API reads under load: run list, run detail, dashboard | reads/s | 0 | 400 | 400 | better (holds 99x the load) | worse (same maximum load, read p99 21 ms against 14 ms) |
| Live updates: 1,000 SSE streams | streams open together | 1000 | 1000 | 1000 | worse (same maximum load, stream p99 231 ms against 123 ms) | worse (same maximum load, stream p99 231 ms against 85 ms) |
| Live updates: 10,000 SSE streams | streams open together | 0 | 10000 | 10000 | better (holds 99x the load) | better (same maximum load, stream p99 357 ms against 708 ms) |
| Multi-tenant: 10 projects with run limits | triggers/s | 0 | 50.0 | 50.0 | better (holds 99x the load) | worse (same maximum load, start p99 204 ms against 132 ms) |

## HTTP job runs, trigger to start to complete

Unit: triggers/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 200 | 50.0 | 50.0 | -75% | +0% |
| Units per second completed at that load | 187 | 47.5 | 49.9 | -73% | +5% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 45.6 | 79.4 | 82.3 | +81% | +4% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 88.6 | 134 | 176 | +99% | +32% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 57.5 | 90.2 | 90.8 | +58% | +1% |
| Commits per unit | 10.9 | 20.4 | 22.1 | +103% | +8% |
| WAL bytes per unit | 10756 | 18848 | 17668 | +64% | -6% |
| Postgres CPU ms per unit | 14.5 | 33.6 | 33.9 | +134% | +1% |
| Server CPU ms per unit | 7.02 | 14.0 | 12.6 | +80% | -10% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 20.6 | 43.0 | 72.6 | +252% | +69% |
| Verdict | | | | worse (holds 0.25x the load) | worse (same maximum load, start p99 176 ms against 134 ms) |
| First step that broke (load: reason) | 300: shed 2.0%; start p99 1593 ms | 100: shed 1.9%; start p99 1019 ms | 100: shed 23.8%; start p99 1452 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 100 | 50.0 | 50.0 | -50% | +0% |
| Units per second completed at that load | 99.9 | 47.3 | 49.9 | -50% | +6% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 41.5 | 49.9 | 36.3 | -13% | -27% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 87.9 | 98.5 | 66.3 | -25% | -33% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 58.3 | 109 | 100 | +72% | -8% |
| Commits per unit | 11.0 | 24.2 | 23.2 | +111% | -4% |
| WAL bytes per unit | 9025 | 27793 | 17858 | +98% | -36% |
| Postgres CPU ms per unit | 12.5 | 30.2 | 18.1 | +44% | -40% |
| Server CPU ms per unit | 5.88 | 11.8 | 7.33 | +25% | -38% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 20.8 | 29.6 | 11.7 | -44% | -60% |
| Verdict | | | | worse (holds 0.5x the load) | better (same maximum load, start p99 66 ms against 99 ms) |
| First step that broke (load: reason) | 150: step failed: count runs: unexpected EOF | 100: shed 4.2% | 100: shed 11.6%; start p99 4719 ms | | |

## Worker-mode runs over 100 gRPC streams

Unit: triggers/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 50.0 | 50.0 | 0 | -100% | -100% |
| Units per second completed at that load | 41.3 | 49.0 | 0 | -100% | -100% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 175 | 172 | 290 | +66% | +69% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 719 | 471 | 1832 | +155% | +289% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 75.2 | 94.6 | 105 | +40% | +11% |
| Commits per unit | 17.7 | 24.0 | 23.0 | +30% | -4% |
| WAL bytes per unit | 16331 | 23726 | 23973 | +47% | +1% |
| Postgres CPU ms per unit | 33.5 | 37.5 | 45.5 | +36% | +21% |
| Server CPU ms per unit | 14.6 | 14.3 | 14.8 | +1% | +3% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 10.0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| connect_secs (extra) | 2.95 | 1.50 | 0.37 | -88% | -75% |
| streams (extra) | 100 | 100 | 100 | +0% | +0% |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 119 | 95.2 | 1720 | +1340% | +1707% |
| Verdict | | | | worse (holds 0x the load) | worse (holds 0x the load) |
| First step that broke (load: reason) | 100: shed 16.6%; start p99 9608 ms | 100: start p99 8973 ms | 50: shed 10.0%; start p99 1832 ms | | |

## Worker-mode runs over 1,000 gRPC streams

Unit: triggers/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 50.0 | 50.0 | n/a | +0% |
| Units per second completed at that load | 0 | 49.6 | 49.6 | n/a | +0% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 563 | 92.4 | 71.3 | -87% | -23% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 1374 | 202 | 159 | -88% | -22% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 77.6 | 129 | 133 | +72% | +4% |
| Commits per unit | 22.4 | 34.5 | 30.0 | +34% | -13% |
| WAL bytes per unit | 18990 | 32032 | 25727 | +35% | -20% |
| Postgres CPU ms per unit | 37.6 | 38.1 | 34.5 | -8% | -9% |
| Server CPU ms per unit | 16.2 | 15.2 | 12.5 | -23% | -18% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| connect_secs (extra) | 7.56 | 3.75 | 0.68 | -91% | -82% |
| streams (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 125 | 54.7 | 45.8 | -63% | -16% |
| Verdict | | | | better (holds 99x the load) | better (same maximum load, start p99 159 ms against 202 ms) |
| First step that broke (load: reason) | 50: start p99 1374 ms | 100: start p99 5359 ms | 100: shed 16.8%; start p99 3042 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 50.0 | 50.0 | 50.0 | +0% | +0% |
| Units per second completed at that load | 46.2 | 47.6 | 47.6 | +3% | +0% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 92.6 | 119 | 71.8 | -22% | -40% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 366 | 784 | 133 | -64% | -83% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 93.4 | 118 | 134 | +44% | +13% |
| Commits per unit | 26.6 | 31.9 | 31.4 | +18% | -2% |
| WAL bytes per unit | 19485 | 28920 | 27986 | +44% | -3% |
| Postgres CPU ms per unit | 31.7 | 42.3 | 36.9 | +16% | -13% |
| Server CPU ms per unit | 14.1 | 15.9 | 13.1 | -7% | -17% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| connect_secs (extra) | 12.1 | 7.25 | 1.19 | -90% | -84% |
| streams (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 107 | 73.0 | 32.9 | -69% | -55% |
| Verdict | | | | better (same maximum load, start p99 133 ms against 366 ms) | better (same maximum load, start p99 133 ms against 784 ms) |
| First step that broke (load: reason) | 100: shed 14.8%; start p99 5628 ms | 100: shed 1.7%; start p99 4643 ms | 100: shed 34.2%; start p99 5931 ms | | |

## Workflow chain of 50 steps

Unit: chains/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 1.00 | 1.00 | n/a | +0% |
| Units per second completed at that load | 0 | 34.5 | 34.9 | n/a | +1% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 93.8 | 110 | 116 | +24% | +6% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 145 | 214 | 127 | -12% | -41% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 1039 | 264 | 303 | -71% | +15% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 80.4 | 158 | 148 | +84% | -6% |
| Commits per unit | 30.3 | 46.0 | 49.8 | +64% | +8% |
| WAL bytes per unit | 13357 | 28712 | 23934 | +79% | -17% |
| Postgres CPU ms per unit | 27.4 | 51.6 | 38.5 | +41% | -25% |
| Server CPU ms per unit | 9.98 | 18.7 | 13.6 | +37% | -27% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 50.0 | 50.0 | 50.0 | +0% | +0% |
| Verdict | | | | better (holds 99x the load) | better (same maximum load, start p99 127 ms against 214 ms) |
| First step that broke (load: reason) | 0.5: handoff p99 1039 ms | 2: handoff p99 1373 ms | 2: handoff p99 1074 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 1.00 | 1.00 | n/a | +0% |
| Units per second completed at that load | 0 | 30.6 | 29.9 | n/a | -2% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 166 | 174 | 159 | -5% | -9% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 1093 | 200 | 265 | -76% | +33% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 1072 | 264 | 414 | -61% | +57% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 83.8 | 159 | 155 | +86% | -3% |
| Commits per unit | 32.0 | 46.9 | 52.1 | +63% | +11% |
| WAL bytes per unit | 40946 | 34321 | 24236 | -41% | -29% |
| Postgres CPU ms per unit | 35.9 | 56.3 | 55.3 | +54% | -2% |
| Server CPU ms per unit | 17.7 | 23.0 | 22.6 | +28% | -1% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 50.0 | 50.0 | 50.0 | +0% | +0% |
| Verdict | | | | better (holds 99x the load) | worse (same maximum load, start p99 265 ms against 200 ms) |
| First step that broke (load: reason) | 0.5: start p99 1093 ms; handoff p99 1072 ms | 2: 246 of 2000 units unfinished; handoff p99 1806 ms | 2: 397 of 2000 units unfinished; handoff p99 1973 ms | | |

## Workflow fan-out 1,000 wide

Unit: fan-outs started together per second unless the unit says otherwise. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 2.00 | 1.00 | 1.00 | -50% | +0% |
| Units per second completed at that load | 92.5 | 58.0 | 78.2 | -15% | +35% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 284 | 343 | 335 | +18% | -3% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 284 | 343 | 335 | +18% | -3% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 12800 | 16743 | 12027 | -6% | -28% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 78.1 | 121 | 120 | +54% | -1% |
| Commits per unit | 22.7 | 32.6 | 31.4 | +38% | -4% |
| WAL bytes per unit | 19827 | 32243 | 30970 | +56% | -4% |
| Postgres CPU ms per unit | 16.3 | 27.3 | 18.9 | +16% | -31% |
| Server CPU ms per unit | 12.5 | 16.6 | 11.8 | -5% | -29% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| Verdict | | | | worse (holds 0.5x the load) | same (same maximum load) |
| First step that broke (load: reason) | 3: 1117 of 3000 units unfinished; took 32 s of a 30 s budget | 2: 763 of 2000 units unfinished | 2: 227 of 2000 units unfinished | | |

## Workflow DAG: 5 levels with fan-in

Unit: runs/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 0 | 0 | n/a | n/a |
| Units per second completed at that load | 0 | 0 | 0 | n/a | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 42.5 | 24.0 | 25.7 | -40% | +7% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 550 | 35.5 | 517 | -6% | +1358% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 1017 | 1004 | 1077 | +6% | +7% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 73.7 | 136 | 122 | +65% | -11% |
| Commits per unit | 25.2 | 39.5 | 40.0 | +59% | +1% |
| WAL bytes per unit | 10769 | 28083 | 26620 | +147% | -5% |
| Postgres CPU ms per unit | 20.8 | 22.5 | 20.8 | +0% | -7% |
| Server CPU ms per unit | 8.52 | 8.11 | 7.01 | -18% | -14% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 11.0 | 11.0 | 11.0 | +0% | +0% |
| Verdict | | | | same (same maximum load) | worse (same maximum load, start p99 517 ms against 35 ms) |
| First step that broke (load: reason) | 2: handoff p99 1017 ms | 2: handoff p99 1004 ms | 2: handoff p99 1077 ms | | |

## Workflow DAG: a diamond

Unit: runs/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 50.0 | 25.0 | 10.0 | -80% | -60% |
| Units per second completed at that load | 189 | 97.1 | 35.9 | -81% | -63% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 21.1 | 20.7 | 51.9 | +146% | +151% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 38.6 | 226 | 254 | +559% | +13% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 860 | 530 | 663 | -23% | +25% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 88.1 | 173 | 158 | +80% | -8% |
| Commits per unit | 31.4 | 49.9 | 50.7 | +62% | +2% |
| WAL bytes per unit | 15817 | 28290 | 25979 | +64% | -8% |
| Postgres CPU ms per unit | 16.1 | 27.5 | 48.2 | +199% | +75% |
| Server CPU ms per unit | 6.25 | 10.8 | 19.6 | +214% | +81% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 4.00 | 4.00 | 4.00 | +0% | +0% |
| Verdict | | | | worse (holds 0.2x the load) | worse (holds 0.4x the load) |
| First step that broke (load: reason) | 100: handoff p99 7087 ms | 50: shed 1.5%; handoff p99 11978 ms | 25: handoff p99 3938 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 10.0 | 10.0 | 10.0 | +0% | +0% |
| Units per second completed at that load | 38.8 | 39.2 | 39.0 | +1% | -0% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 49.5 | 36.0 | 80.4 | +63% | +123% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 268 | 85.3 | 303 | +13% | +255% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | 389 | 444 | 416 | +7% | -6% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 87.5 | 167 | 161 | +83% | -4% |
| Commits per unit | 29.3 | 50.0 | 52.5 | +79% | +5% |
| WAL bytes per unit | 11971 | 28203 | 28668 | +139% | +2% |
| Postgres CPU ms per unit | 26.7 | 43.9 | 57.1 | +114% | +30% |
| Server CPU ms per unit | 14.5 | 18.2 | 23.3 | +60% | +28% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| steps_never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| steps_per_run (extra) | 4.00 | 4.00 | 4.00 | +0% | +0% |
| Verdict | | | | worse (same maximum load, start p99 303 ms against 268 ms) | worse (same maximum load, start p99 303 ms against 85 ms) |
| First step that broke (load: reason) | 25: handoff p99 4119 ms | 25: handoff p99 7663 ms | 25: handoff p99 5224 ms | | |

## Schedules: 10,000 due at once and steady cron

Unit: schedules due at once per second unless the unit says otherwise. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 4000 | 1000 | n/a | -75% |
| Units per second completed at that load | 0 | 268 | 93.9 | n/a | -65% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | n/a | 2488 | 8926 | n/a | +259% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | 3779 | 13737 | n/a | +264% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 0.01 | 41.5 | 54.7 | +646073% | +32% |
| Commits per unit | 0.01 | 7.96 | 12.4 | +94476% | +55% |
| WAL bytes per unit | 0.04 | 17502 | 17048 | +39575443% | -3% |
| Postgres CPU ms per unit | 0.53 | 6.88 | 24.4 | +4533% | +255% |
| Server CPU ms per unit | 0.32 | 2.17 | 7.11 | +2100% | +228% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 1000 | 0 | 0 | -100% | n/a |
| Verdict | | | | better (holds 99x the load) | worse (holds 0.25x the load) |
| First step that broke (load: reason) | 1000: 1300 of 1300 units unfinished | 10000: took 47 s of a 30 s budget | 4000: took 49 s of a 30 s budget | | |

## Event send that resumes N waiting runs

Unit: waiting runs resumed by one event per second unless the unit says otherwise. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 1000 | 300 | 1000 | +0% | +233% |
| Units per second completed at that load | 57.2 | 39.5 | 42.8 | -25% | +9% |
| Resume (event send to next step start) p50 at common load (ms) | 1520 | 1280 | 2408 | +58% | +88% |
| Resume (event send to next step start) p99 at common load (ms) | 2347 | 2360 | 2736 | +17% | +16% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 70.0 | 129 | 119 | +70% | -8% |
| Commits per unit | 14.2 | 21.0 | 16.7 | +18% | -21% |
| WAL bytes per unit | 11124 | 25769 | 26856 | +141% | +4% |
| Postgres CPU ms per unit | 35.1 | 49.2 | 49.9 | +42% | +1% |
| Server CPU ms per unit | 12.3 | 14.1 | 14.4 | +17% | +2% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_resumed (extra) | 0 | 0 | 0 | n/a | n/a |
| parked (extra) | 100 | 100 | 100 | +0% | +0% |
| resolved (extra) | 100 | 100 | 100 | +0% | +0% |
| send_ms (extra) | 2322 | 2352 | 1712 | -26% | -27% |
| Verdict | | | | worse (same maximum load, resume p99 2736 ms against 2347 ms) | better (holds 3.3x the load) |
| First step that broke (load: reason) | 2000: 1000 of 2000 units unfinished | 1000: 17 of 1000 units unfinished; took 31 s of a 30 s budget | 2000: errors 0.15%; 997 of 1997 units unfinished; took 43 s of a 30 s budget | | |

## Job chaining: a completed job triggers the next

Unit: chains/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 50.0 | 50.0 | n/a | +0% |
| Units per second completed at that load | 0 | 97.9 | 98.8 | n/a | +1% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 52.8 | 62.9 | 54.4 | +3% | -13% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 84.8 | 132 | 112 | +32% | -15% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | 203 | 253 | n/a | +25% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 43.0 | 92.2 | 93.7 | +118% | +2% |
| Commits per unit | 9.79 | 24.3 | 22.4 | +129% | -8% |
| WAL bytes per unit | 6500 | 19706 | 20318 | +213% | +3% |
| Postgres CPU ms per unit | 14.1 | 32.9 | 27.9 | +98% | -15% |
| Server CPU ms per unit | 6.25 | 11.8 | 9.50 | +52% | -19% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| chained_runs (extra) | 0 | 450 | 450 | n/a | +0% |
| Verdict | | | | better (holds 99x the load) | better (same maximum load, start p99 112 ms against 132 ms) |
| First step that broke (load: reason) | 25: 300 of 600 units unfinished | 75: start p99 1430 ms; handoff p99 1445 ms | 75: shed 2.3%; start p99 8505 ms; handoff p99 8519 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 50.0 | 50.0 | n/a | +0% |
| Units per second completed at that load | 0 | 90.2 | 93.8 | n/a | +4% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 64.1 | 56.9 | 39.1 | -39% | -31% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 172 | 109 | 76.3 | -56% | -30% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | 594 | 383 | n/a | -36% |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 42.1 | 96.4 | 94.2 | +124% | -2% |
| Commits per unit | 9.42 | 22.5 | 24.2 | +157% | +8% |
| WAL bytes per unit | 6105 | 19993 | 17916 | +193% | -10% |
| Postgres CPU ms per unit | 18.3 | 26.6 | 22.7 | +24% | -15% |
| Server CPU ms per unit | 9.40 | 10.7 | 7.92 | -16% | -26% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| chained_runs (extra) | 0 | 450 | 450 | n/a | +0% |
| Verdict | | | | better (holds 99x the load) | better (same maximum load, start p99 76 ms against 109 ms) |
| First step that broke (load: reason) | 25: 300 of 600 units unfinished | 75: start p99 1273 ms; handoff p99 1296 ms | 75: shed 34.6%; start p99 10939 ms; handoff p99 6086 ms | | |

## Log drain deliveries

Unit: triggers/s per second unless the unit says otherwise. Kind: rate.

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

Unit: triggers/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 75.0 | 75.0 | n/a | +0% |
| Units per second completed at that load | 0 | 71.3 | 74.6 | n/a | +5% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 54.9 | 51.5 | 65.3 | +19% | +27% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 107 | 77.1 | 115 | +7% | +49% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | 6560 | 45.8 | 96.4 | -99% | +110% |
| Statements per unit | 73.5 | 152 | 134 | +82% | -12% |
| Commits per unit | 17.8 | 37.2 | 33.4 | +88% | -10% |
| WAL bytes per unit | 14769 | 28015 | 24986 | +69% | -11% |
| Postgres CPU ms per unit | 24.2 | 41.1 | 54.2 | +124% | +32% |
| Server CPU ms per unit | 8.70 | 15.8 | 21.6 | +148% | +37% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0.33 | 0 | 0 | -100% | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| deliveries_missing (extra) | 0 | 0 | 0 | n/a | n/a |
| Verdict | | | | better (holds 99x the load) | worse (same maximum load, start p99 115 ms against 77 ms) |
| First step that broke (load: reason) | 25: delivery p99 6560 ms | 100: shed 3.3% | 100: shed 39.1%; start p99 1744 ms | | |

## API reads under load: run list, run detail, dashboard

Unit: reads/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 400 | 400 | n/a | +0% |
| Units per second completed at that load | 0 | 400 | 400 | n/a | +0% |
| Read (all routes) p50 at common load (ms) | 223 | 2.68 | 4.82 | -98% | +80% |
| Read (all routes) p99 at common load (ms) | 8376 | 13.6 | 21.0 | -100% | +54% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 20.1 | 4.90 | 5.51 | -73% | +13% |
| Commits per unit | 4.54 | 2.43 | 3.95 | -13% | +63% |
| WAL bytes per unit | 3082 | 27.6 | 966 | -69% | +3403% |
| Postgres CPU ms per unit | 152 | 2.95 | 4.05 | -97% | +37% |
| Server CPU ms per unit | 9.01 | 1.83 | 3.32 | -63% | +81% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 69.6 | 0 | 0 | -100% | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| seed_runs (extra) | 2819 | 2947 | 792 | -72% | -73% |
| Verdict | | | | better (holds 99x the load) | worse (same maximum load, read p99 21 ms against 14 ms) |
| First step that broke (load: reason) | 100: shed 69.6%; read p99 8376 ms | 800: shed 12.1% | 800: shed 1.3% | | |

## Live updates: 1,000 SSE streams

Unit: streams open together per second unless the unit says otherwise. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 1000 | 1000 | 1000 | +0% | +0% |
| Units per second completed at that load | 22.7 | 23.2 | 23.5 | +4% | +2% |
| Stream event (run ended to event received) p50 at common load (ms) | 70.1 | 46.2 | 147 | +110% | +218% |
| Stream event (run ended to event received) p99 at common load (ms) | 123 | 85.1 | 231 | +88% | +171% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 10.5 | 13.7 | 15.7 | +50% | +15% |
| Commits per unit | 4.81 | 5.44 | 5.63 | +17% | +3% |
| WAL bytes per unit | 556 | 902 | 620 | +11% | -31% |
| Postgres CPU ms per unit | 12.2 | 9.45 | 9.87 | -19% | +4% |
| Server CPU ms per unit | 9.48 | 6.14 | 6.04 | -36% | -2% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| open_retries (extra) | 1633 | 916 | 2027 | +24% | +121% |
| open_secs (extra) | 4.71 | 3.57 | 4.49 | -5% | +26% |
| server_rss_mb (extra) | 188 | 158 | 158 | -16% | +0% |
| streams_open_before_run_ended (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| streams_opened (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| streams_with_terminal_event (extra) | 1000 | 1000 | 1000 | +0% | +0% |
| Verdict | | | | worse (same maximum load, stream p99 231 ms against 123 ms) | worse (same maximum load, stream p99 231 ms against 85 ms) |
| First step that broke (load: reason) | held every step | held every step | held every step | | |

## Live updates: 10,000 SSE streams

Unit: streams open together per second unless the unit says otherwise. Kind: burst.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 10000 | 10000 | n/a | +0% |
| Units per second completed at that load | 0 | 164 | 165 | n/a | +0% |
| Stream event (run ended to event received) p50 at common load (ms) | 310 | 368 | 133 | -57% | -64% |
| Stream event (run ended to event received) p99 at common load (ms) | 680 | 708 | 357 | -47% | -50% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 2.92 | 3.58 | 5.62 | +92% | +57% |
| Commits per unit | 2.34 | 2.47 | 2.50 | +7% | +1% |
| WAL bytes per unit | 71.3 | 363 | 101 | +42% | -72% |
| Postgres CPU ms per unit | 2.96 | 1.79 | 1.36 | -54% | -24% |
| Server CPU ms per unit | 4.44 | 3.57 | 2.99 | -33% | -16% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| open_retries (extra) | 44798 | 30445 | 48798 | +9% | +60% |
| open_secs (extra) | 24.4 | 15.8 | 16.0 | -35% | +1% |
| server_rss_mb (extra) | 1289 | 942 | 894 | -31% | -5% |
| streams_open_before_run_ended (extra) | 10000 | 10000 | 10000 | +0% | +0% |
| streams_opened (extra) | 10000 | 10000 | 10000 | +0% | +0% |
| streams_with_terminal_event (extra) | 9969 | 10000 | 10000 | +0% | +0% |
| Verdict | | | | better (holds 99x the load) | better (same maximum load, stream p99 357 ms against 708 ms) |
| First step that broke (load: reason) | 10000: 31 of 10000 units unfinished | held every step | held every step | | |

## Multi-tenant: 10 projects with run limits

Unit: triggers/s per second unless the unit says otherwise. Kind: rate.

### Default configuration

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 0 | 50.0 | 50.0 | n/a | +0% |
| Units per second completed at that load | 0 | 47.7 | 46.6 | n/a | -2% |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 132 | 65.5 | 75.4 | -43% | +15% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 572 | 132 | 204 | -64% | +54% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 50.9 | 102 | 96.6 | +90% | -5% |
| Commits per unit | 9.29 | 22.2 | 22.8 | +146% | +3% |
| WAL bytes per unit | 10526 | 21266 | 19407 | +84% | -9% |
| Postgres CPU ms per unit | 29.6 | 33.3 | 33.0 | +12% | -1% |
| Server CPU ms per unit | 11.8 | 12.7 | 12.4 | +4% | -2% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 1.67 | 0 | 0 | -100% | n/a |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 114 | 31.4 | 64.9 | -43% | +107% |
| Verdict | | | | better (holds 99x the load) | worse (same maximum load, start p99 204 ms against 132 ms) |
| First step that broke (load: reason) | 50: shed 1.7% | 100: shed 2.7% | 100: start p99 1332 ms | | |

### Tuned: DB_MAX_CONNS=200

| Figure | A | B | C | C vs A | C vs B |
|---|---:|---:|---:|---:|---:|
| Max sustainable load | 50.0 | 0 | 50.0 | +0% | n/a |
| Units per second completed at that load | 49.4 | 0 | 49.3 | -0% | n/a |
| Start (trigger to the customer endpoint) p50 at common load (ms) | 113 | 196 | 198 | +75% | +1% |
| Start (trigger to the customer endpoint) p99 at common load (ms) | 338 | 953 | 465 | +37% | -51% |
| Handoff (step or chained run behind its predecessor) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Delivery (customer answered to first webhook attempt) p99 at common load (ms) | n/a | n/a | n/a | n/a | n/a |
| Statements per unit | 51.7 | 72.4 | 78.4 | +52% | +8% |
| Commits per unit | 9.95 | 16.4 | 17.7 | +78% | +8% |
| WAL bytes per unit | 10684 | 20450 | 19140 | +79% | -6% |
| Postgres CPU ms per unit | 26.7 | 40.4 | 41.0 | +54% | +2% |
| Server CPU ms per unit | 11.8 | 14.0 | 12.9 | +9% | -8% |
| Error rate at common load (%) | 0 | 0 | 0 | n/a | n/a |
| Shed rate at common load (%) | 0 | 1.67 | 0 | n/a | -100% |
| Endpoint circuits open (a cell with any is invalid) | 0 | 0 | 0 | n/a | n/a |
| never_started (extra) | 0 | 0 | 0 | n/a | n/a |
| trigger_api_p99_ms (extra) | 81.1 | 483 | 123 | +51% | -75% |
| Verdict | | | | worse (same maximum load, start p99 465 ms against 338 ms) | better (holds 99x the load) |
| First step that broke (load: reason) | 100: shed 2.4% | 50: shed 1.7% | 100: shed 3.3%; start p99 3938 ms | | |

